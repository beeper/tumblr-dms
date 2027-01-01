package connector

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/util/shape"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/beeper/tumblr-dms/pkg/tumblr"
	"github.com/beeper/tumblr-dms/pkg/tumblrid"
)

var _ bridgev2.BackfillingNetworkAPI = (*TumblrClient)(nil)
var _ bridgev2.BackfillingNetworkAPIWithLimits = (*TumblrClient)(nil)

func (tc *TumblrClient) GetBackfillMaxBatchCount(_ context.Context, portal *bridgev2.Portal, _ *database.BackfillTask) int {
	if tc == nil || tc.userLogin == nil || tc.userLogin.Bridge == nil {
		return 0
	}
	queueConfig := tc.userLogin.Bridge.Config.Backfill.Queue
	if portal == nil || portal.RoomType == "" {
		return queueConfig.MaxBatches
	}
	return queueConfig.GetOverride(string(portal.RoomType))
}

func (tc *TumblrClient) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	if !tc.beginOwnedOperation() {
		return nil, bridgev2.ErrNotLoggedIn
	}
	defer tc.endOwnedOperation()
	if params.Portal == nil {
		return &bridgev2.FetchMessagesResponse{HasMore: false}, nil
	}
	conversationID, err := conversationIDFromPortal(params.Portal, "portal is required to fetch Tumblr messages")
	if err != nil {
		return nil, err
	}
	if params.ThreadRoot != "" || (params.Forward && params.Cursor != "") {
		return &bridgev2.FetchMessagesResponse{
			Forward: params.Forward,
			HasMore: false,
		}, nil
	}
	count := tc.backfillLimit(params.Count)

	if params.Forward {
		messages, ok := params.BundledData.([]tumblr.Message)
		if ok {
			return tc.backfillResponseFromMessagesWithAnchorAndLimit(ctx, params.Portal, messages, params.AnchorMessage, count)
		}
		return &bridgev2.FetchMessagesResponse{
			Forward: true,
			HasMore: false,
		}, nil
	}

	if err := tc.requireLoggedIn(); err != nil {
		return nil, err
	}
	if params.Portal.UserBlocked {
		if params.Task != nil && params.Task.FromQueue {
			tc.backfillRearmPending.Store(true)
			return &bridgev2.FetchMessagesResponse{Pending: true}, nil
		}
		return nil, fmt.Errorf("cannot backfill messages while this Tumblr blog is blocked")
	}
	if params.Task != nil && params.Task.FromQueue && tc.remoteForbidden.Load() {
		tc.backfillRearmPending.Store(true)
		return &bridgev2.FetchMessagesResponse{Pending: true}, nil
	}
	meta, err := tc.validatedLoginMetadata()
	if err != nil {
		return nil, err
	}
	cursor := string(params.Cursor)
	if cursor == "" && params.AnchorMessage != nil && !params.AnchorMessage.Timestamp.IsZero() {
		cursor = fmt.Sprintf("%d", params.AnchorMessage.Timestamp.UnixMilli())
	}
	client, err := tc.tumblrClient()
	if err != nil {
		return nil, err
	}
	resp, err := client.GetConversationBefore(ctx, meta.SelectedBlogName, conversationID, count, cursor)
	if err != nil {
		err = tc.handleRemoteError(err)
		logTumblrDriftError(tc.log(), err, "Failed to fetch Tumblr conversation history for backfill")
		return nil, err
	}
	if err = validateConversationHistoryResponse(conversationID, resp); err != nil {
		logTumblrDriftError(tc.log(), err, "Tumblr conversation history response had an unexpected shape")
		return nil, err
	}
	if resp.Conversation != nil && len(resp.Conversation.Messages.UnknownShape) > 0 {
		if log := tc.log(); log != nil {
			log.Warn().Strs("response_shape", resp.Conversation.Messages.UnknownShape).Msg("Tumblr conversation messages page had an unrecognized shape")
		}
	}
	backfill, err := tc.backfillResponseFromMessages(ctx, params.Portal, resp.Messages, false)
	if err != nil {
		return nil, err
	}
	nextBefore, err := resp.NextBefore()
	if err != nil {
		logTumblrDriftError(tc.log(), err, "Tumblr conversation history pagination link was invalid")
		return nil, err
	}
	if nextBefore = strings.TrimSpace(nextBefore); nextBefore != "" {
		backfill.Cursor = networkid.PaginationCursor(nextBefore)
		backfill.HasMore = true
	}
	tc.markConversationMessagesSeen(conversationID, resp.Messages)
	return backfill, nil
}

func validateConversationHistoryResponse(conversationID string, resp *tumblr.ConversationMessagesResponse) error {
	if resp == nil {
		return fmt.Errorf("conversation history response is missing")
	}
	if resp.Conversation == nil {
		return conversationHistoryShapeError("conversation history response did not include conversation metadata", resp.RawShape)
	}
	if !validRemoteID(resp.Conversation.ID) {
		return conversationHistoryShapeError("conversation history response did not include a valid conversation ID", resp.RawShape)
	}
	if resp.Conversation.ID != conversationID {
		return fmt.Errorf("conversation history response ID did not match requested conversation")
	}
	return nil
}

func conversationHistoryShapeError(message string, rawShape []string) error {
	if len(rawShape) > 0 {
		return &tumblr.ResponseShapeError{Message: message, ResponseShape: rawShape}
	}
	return fmt.Errorf("%s", message)
}

func (tc *TumblrClient) backfillLimit(requested int) int {
	limit := tumblr.MaxMessagesPageSize
	if tc != nil && tc.connector != nil {
		limit = tc.connector.Config.ConversationHistoryPageLimit()
	}
	if requested <= 0 || requested > limit {
		return limit
	}
	return requested
}

func (tc *TumblrClient) backfillResponseFromMessages(ctx context.Context, portal *bridgev2.Portal, messages []tumblr.Message, forward bool) (*bridgev2.FetchMessagesResponse, error) {
	return tc.backfillResponseFromMessagesWithFallbackAndLimit(ctx, portal, messages, forward, time.Now(), 0)
}

func (tc *TumblrClient) backfillResponseFromMessagesWithAnchorAndLimit(ctx context.Context, portal *bridgev2.Portal, messages []tumblr.Message, anchor *database.Message, limit int) (*bridgev2.FetchMessagesResponse, error) {
	fallbackTimestamp := time.Now()
	messages = messagesAfterAnchor(messages, anchor, fallbackTimestamp)
	return tc.backfillResponseFromMessagesWithFallbackAndLimit(ctx, portal, messages, true, fallbackTimestamp, limit)
}

func (tc *TumblrClient) backfillResponseFromMessagesWithFallbackAndLimit(ctx context.Context, portal *bridgev2.Portal, messages []tumblr.Message, forward bool, fallbackTimestamp time.Time, limit int) (*bridgev2.FetchMessagesResponse, error) {
	messages = sortedMessagesWithReference(messages, fallbackTimestamp)
	backfillMessages := make([]*bridgev2.BackfillMessage, 0, len(messages))
	seenIDs := make(map[string]struct{}, len(messages))
	for _, message := range messages {
		if !validRemoteID(message.ID) {
			if log := tc.log(); log != nil {
				if evt := log.Warn(); evt.Enabled() {
					evt.Str("message_type", logMessageType(message.Type)).
						Strs("payload_shape", shape.JSON(message.Raw, 4)).
						Msg("Skipping Tumblr message without a valid ID")
				}
			}
			continue
		}
		if _, ok := seenIDs[message.ID]; ok {
			continue
		}
		seenIDs[message.ID] = struct{}{}
		ts := messageTimestampWithFallback(message, fallbackTimestamp)
		converted, err := tc.convertTumblrMessageForBackfill(ctx, portal, message)
		if err != nil {
			return nil, err
		}
		backfillMessages = append(backfillMessages, &bridgev2.BackfillMessage{
			ConvertedMessage: converted,
			Sender:           tc.senderFromMessage(message),
			ID:               tumblrid.MakeMessageID(message.ID),
			TxnID:            "",
			Timestamp:        ts,
			StreamOrder:      ts.UnixMilli(),
		})
	}
	if limit > 0 && len(backfillMessages) > limit {
		backfillMessages = backfillMessages[len(backfillMessages)-limit:]
	}
	return &bridgev2.FetchMessagesResponse{
		Messages:                backfillMessages,
		Forward:                 forward,
		HasMore:                 false,
		AggressiveDeduplication: true,
	}, nil
}

func (tc *TumblrClient) convertTumblrMessageForBackfill(ctx context.Context, portal *bridgev2.Portal, message tumblr.Message) (*bridgev2.ConvertedMessage, error) {
	if !messageCanUseImageMedia(message) {
		return tc.convertTumblrMessage(message), nil
	}
	return tc.convertTumblrMessageWithMedia(ctx, portal, tc.backfillMediaUploader(), message, false)
}

func (tc *TumblrClient) backfillMediaUploader() bridgev2.MatrixAPI {
	if tc == nil || tc.userLogin == nil || tc.userLogin.Bridge == nil {
		return nil
	}
	return tc.userLogin.Bridge.Bot
}

func messagesAfterAnchor(messages []tumblr.Message, anchor *database.Message, fallbackTimestamp time.Time) []tumblr.Message {
	if anchor == nil {
		return messages
	}
	anchorID := string(anchor.ID)
	filtered := make([]tumblr.Message, 0, len(messages))
	for _, message := range messages {
		if message.ID == anchorID {
			continue
		}
		if !anchor.Timestamp.IsZero() {
			if saneTS, ok := saneTumblrTimestamp(message.Timestamp, fallbackTimestamp); !ok || saneTS.Before(anchor.Timestamp) {
				continue
			}
		}
		filtered = append(filtered, message)
	}
	return filtered
}

func (tc *TumblrClient) seedInitialBackfillCursor(ctx context.Context, portalKey networkid.PortalKey, cursor string) {
	if cursor == "" || tc == nil || tc.connector == nil || tc.connector.Bridge == nil ||
		tc.connector.Bridge.DB == nil || tc.connector.Bridge.DB.BackfillTask == nil ||
		tc.userLogin == nil || tc.userLogin.UserLogin == nil {
		return
	}
	task, err := tc.connector.Bridge.DB.BackfillTask.GetNextForPortal(ctx, portalKey, false)
	if err != nil || task == nil || task.UserLoginID != tc.userLogin.ID || task.IsDone || task.Cursor != "" {
		return
	}
	task.Cursor = networkid.PaginationCursor(cursor)
	if err := tc.connector.Bridge.DB.BackfillTask.Update(ctx, task); err != nil && ctx.Err() == nil {
		if log := tc.log(); log != nil {
			log.Warn().Err(err).Object("portal_key", portalKey).Msg("Failed to save initial Tumblr backfill cursor")
		}
	}
}

func (tc *TumblrClient) pausePortalBackfillTask(ctx context.Context, portalKey networkid.PortalKey) {
	if tc == nil || tc.connector == nil || tc.connector.Bridge == nil ||
		tc.connector.Bridge.DB == nil || tc.connector.Bridge.DB.BackfillTask == nil ||
		tc.userLogin == nil || tc.userLogin.UserLogin == nil {
		return
	}
	task, err := tc.connector.Bridge.DB.BackfillTask.GetNextForPortal(ctx, portalKey, false)
	if err != nil || task == nil || task.UserLoginID != tc.userLogin.ID || task.QueueDone ||
		task.NextDispatchMinTS.Equal(database.BackfillNextDispatchNever) {
		return
	}
	task.NextDispatchMinTS = database.BackfillNextDispatchNever
	if err := tc.connector.Bridge.DB.BackfillTask.Update(ctx, task); err != nil && ctx.Err() == nil {
		if log := tc.log(); log != nil {
			log.Warn().Err(err).Object("portal_key", portalKey).Msg("Failed to pause Tumblr backfill task for blocked chat")
		}
	}
}

func (tc *TumblrClient) rearmPortalBackfillTask(ctx context.Context, portalKey networkid.PortalKey) {
	if tc == nil || tc.connector == nil || tc.connector.Bridge == nil || tc.connector.Bridge.Config == nil ||
		!tc.connector.Bridge.Config.Backfill.Enabled || !tc.connector.Bridge.Config.Backfill.Queue.Enabled ||
		tc.connector.Bridge.DB == nil || tc.connector.Bridge.DB.BackfillTask == nil ||
		tc.userLogin == nil || tc.userLogin.UserLogin == nil {
		return
	}
	rearmed, ok := tc.rearmSingleBackfillTask(ctx, portalKey, time.Now())
	if rearmed {
		tc.connector.Bridge.WakeupBackfillQueue()
	}
	if !ok {
		tc.backfillRearmPending.Store(true)
	}
}

func (tc *TumblrClient) rearmSingleBackfillTask(ctx context.Context, portalKey networkid.PortalKey, now time.Time) (bool, bool) {
	task, err := tc.connector.Bridge.DB.BackfillTask.GetNextForPortal(ctx, portalKey, false)
	if err != nil {
		if ctx.Err() == nil {
			if log := tc.log(); log != nil {
				log.Warn().Err(err).Object("portal_key", portalKey).Msg("Failed to check Tumblr backfill task on reconnect")
			}
		}
		return false, false
	}
	if task == nil || task.UserLoginID != tc.userLogin.ID || task.QueueDone {
		return false, true
	}
	switch {
	case task.NextDispatchMinTS.Equal(database.BackfillNextDispatchNever):
		if err := tc.connector.Bridge.DB.BackfillTask.EnsureExists(ctx, portalKey, tc.userLogin.ID); err != nil {
			if ctx.Err() == nil {
				if log := tc.log(); log != nil {
					log.Warn().Err(err).Object("portal_key", portalKey).Msg("Failed to resume paused Tumblr backfill task")
				}
			}
			return false, false
		}
		return true, true
	case task.NextDispatchMinTS.After(now.Add(database.UnfinishedBackfillBackoff)):
		task.NextDispatchMinTS = now
		if err := tc.connector.Bridge.DB.BackfillTask.Update(ctx, task); err != nil {
			if ctx.Err() == nil {
				if log := tc.log(); log != nil {
					log.Warn().Err(err).Object("portal_key", portalKey).Msg("Failed to resume deferred Tumblr backfill task")
				}
			}
			return false, false
		}
		return true, true
	default:
		return false, true
	}
}

func (tc *TumblrClient) rearmPausedBackfillTasks(ctx context.Context, generation *connectionGeneration) bool {
	if !tc.beginOwnedOperation() {
		return true
	}
	defer tc.endOwnedOperation()
	if tc == nil || tc.connector == nil || tc.connector.Bridge == nil || tc.connector.Bridge.Config == nil ||
		!tc.connector.Bridge.Config.Backfill.Enabled || !tc.connector.Bridge.Config.Backfill.Queue.Enabled ||
		tc.connector.Bridge.DB == nil || tc.connector.Bridge.DB.UserPortal == nil || tc.connector.Bridge.DB.BackfillTask == nil ||
		tc.userLogin == nil || tc.userLogin.UserLogin == nil {
		return true
	}
	if !tc.isCurrentGeneration(generation) {
		return false
	}
	userPortals, err := tc.connector.Bridge.DB.UserPortal.GetAllForLogin(ctx, tc.userLogin.UserLogin)
	if err != nil {
		if ctx.Err() == nil {
			if log := tc.log(); log != nil {
				log.Warn().Err(err).Msg("Failed to load Tumblr portals to resume paused backfill tasks")
			}
		}
		return false
	}
	now := time.Now()
	rearmed := false
	completed := true
	for _, up := range userPortals {
		if ctx.Err() != nil || !tc.isCurrentGeneration(generation) {
			return false
		}
		portal, portalErr := tc.connector.Bridge.GetExistingPortalByKey(ctx, up.Portal)
		if portalErr != nil {
			if ctx.Err() == nil {
				if log := tc.log(); log != nil {
					log.Warn().Err(portalErr).Object("portal_key", up.Portal).Msg("Failed to load Tumblr portal before resuming backfill task")
				}
			}
			completed = false
			continue
		}
		if portal != nil && portal.UserBlocked {
			continue
		}
		taskRearmed, ok := tc.rearmSingleBackfillTask(ctx, up.Portal, now)
		if taskRearmed {
			rearmed = true
		}
		if !ok {
			completed = false
		}
	}
	if rearmed && tc.isCurrentGeneration(generation) {
		tc.connector.Bridge.WakeupBackfillQueue()
	}
	return completed
}
