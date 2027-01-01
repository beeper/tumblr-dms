package connector

import (
	"context"
	"errors"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/id"

	"github.com/beeper/tumblr-dms/pkg/tumblr"
)

var _ bridgev2.UserBlockingNetworkAPI = (*TumblrClient)(nil)

func (tc *TumblrClient) blockTarget(portal *bridgev2.Portal) (owner, peer string, err error) {
	meta, err := tc.validatedLoginMetadata()
	if err != nil {
		return "", "", err
	}
	if !tumblr.IsBlogUUID(meta.SelectedBlogUUID) ||
		string(tc.userLogin.ID) != meta.SelectedBlogUUID ||
		portal == nil || portal.Portal == nil ||
		portal.RoomType != database.RoomTypeDM ||
		portal.PortalKey != tc.portalKey(string(portal.ID)) ||
		isPendingDMPortalID(string(portal.ID)) ||
		!tumblr.IsBlogUUID(string(portal.OtherUserID)) ||
		tumblrUserIDMatchesLogin(portal.OtherUserID, meta) {
		return "", "", bridgev2.ErrNonDMBlockUser
	}
	return meta.SelectedBlogUUID, string(portal.OtherUserID), nil
}

func (tc *TumblrClient) HandleMatrixBlockUser(ctx context.Context, msg *bridgev2.MatrixBlockUser) error {
	if !tc.beginOwnedOperation() {
		return errTumblrClientRetired
	}
	defer tc.endOwnedOperation()
	if err := tc.requireLoggedIn(); err != nil {
		return err
	}
	if msg == nil || msg.Content == nil || msg.OrigSender != nil || msg.Content.ReportSpam {
		return errors.New("invalid Tumblr block request or unsupported spam report")
	}
	owner, peer, err := tc.blockTarget(msg.Portal)
	if err != nil {
		return err
	}
	if msg.Portal.MXID == "" {
		return bridgev2.ErrNonDMBlockUser
	}
	client, err := tc.tumblrClient()
	if err != nil {
		return err
	}
	lockCtx, release, err := tc.acquireOutboundSubmissionLock(ctx)
	if err != nil {
		return err
	}
	defer release()
	tc.dmBlockRevision.Add(1)
	defer tc.dmBlockRevision.Add(1)
	if err = tc.handleRemoteError(client.SetBlogBlocked(lockCtx, owner, peer, msg.Content.Block)); err != nil {
		return err
	}
	if msg.Content.Block {
		tc.pausePortalBackfillTask(lockCtx, msg.Portal.PortalKey)
	} else {
		if err = tc.connector.DB.Jobs.PutLiveConversation(lockCtx, tc.userLogin.ID, string(msg.Portal.ID)); err != nil {
			return err
		}
		tc.wakeInboundSync()
	}
	return nil
}

func (tc *TumblrClient) resyncDMBlock(portal *bridgev2.Portal) {
	if time.Now().UnixNano() < tc.dmBlockRetryAfter.Load() {
		return
	}
	owner, peer, err := tc.blockTarget(portal)
	if err != nil || portal.MXID == "" {
		return
	}
	if last, ok := tc.dmBlockResyncLast.Load(portal.PortalKey); ok && time.Since(last.(time.Time)) < 10*time.Minute {
		return
	}
	roomID := portal.MXID
	portalKey := portal.PortalKey
	revision := tc.dmBlockRevision.Load()
	go func() {
		refresh := func(ctx context.Context) (bool, bool, error) {
			if _, loaded := tc.dmBlockResyncInFlight.LoadOrStore(portalKey, true); loaded {
				return false, false, nil
			}
			defer tc.dmBlockResyncInFlight.Delete(portalKey)
			if last, ok := tc.dmBlockResyncLast.Load(portalKey); ok && time.Since(last.(time.Time)) < 10*time.Minute {
				return false, false, nil
			}
			if !tc.beginOwnedOperation() {
				return false, false, errTumblrClientRetired
			}
			defer tc.endOwnedOperation()
			if err := tc.requireLoggedIn(); err != nil {
				return false, false, err
			}
			client, err := tc.tumblrClient()
			if err != nil {
				return false, false, err
			}
			if time.Now().UnixNano() < tc.dmBlockRetryAfter.Load() {
				return false, false, nil
			}
			blockedBlogs, _, err := tc.blockedBlogUUIDs(ctx, client, owner, false)
			if err != nil {
				if ctx.Err() == nil {
					retryAfter := time.Now().Add(30 * time.Second).UnixNano()
					for previous := tc.dmBlockRetryAfter.Load(); previous < retryAfter; previous = tc.dmBlockRetryAfter.Load() {
						if tc.dmBlockRetryAfter.CompareAndSwap(previous, retryAfter) {
							break
						}
					}
				}
				return false, false, tc.handleRemoteError(err)
			}
			return blockedBlogs[peer], true, nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		blocked, ok, err := refresh(ctx)
		if err != nil {
			if ctx.Err() == nil {
				logTumblrDriftError(tc.log(), err, "Failed to refresh Tumblr block list")
			}
			return
		}
		if !ok {
			return
		}
		tc.queueDMBlockResync(portalKey, owner, peer, roomID, revision, blocked)
	}()
}

func (tc *TumblrClient) applyDMBlockState(
	portalKey networkid.PortalKey,
	owner, peer string,
	roomID id.RoomID,
	revision uint64,
	blocked bool,
) {
	if !tc.beginOwnedOperation() {
		return
	}
	go func() {
		defer tc.endOwnedOperation()
		tc.queueDMBlockResync(portalKey, owner, peer, roomID, revision, blocked)
	}()
}

func (tc *TumblrClient) queueDMBlockResync(
	portalKey networkid.PortalKey,
	owner, peer string,
	roomID id.RoomID,
	revision uint64,
	blocked bool,
) {
	tc.userLogin.QueueRemoteEvent(&simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventChatResync, PortalKey: portalKey},
		GetChatInfoFunc: func(ctx context.Context, current *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
			if tc.dmBlockRevision.Load() != revision {
				return nil, nil
			}
			currentOwner, currentPeer, err := tc.blockTarget(current)
			if err != nil || currentOwner != owner || currentPeer != peer || current.MXID != roomID {
				return nil, errors.New("block target changed before refresh")
			}
			if err = tc.requireLoggedIn(); err != nil {
				return nil, err
			}
			tc.dmBlockResyncLast.Store(portalKey, time.Now())
			info := &bridgev2.ChatInfo{UserBlocked: &blocked}
			if blocked && !current.UserBlocked {
				info.ExtraUpdates = func(updateCtx context.Context, portal *bridgev2.Portal) bool {
					tc.pausePortalBackfillTask(updateCtx, portal.PortalKey)
					return false
				}
			} else if !blocked && current.UserBlocked {
				info.ExtraUpdates = func(updateCtx context.Context, portal *bridgev2.Portal) bool {
					tc.rearmPortalBackfillTask(updateCtx, portal.PortalKey)
					tc.backfillRearmPending.Store(true)
					return false
				}
			}
			return info, nil
		},
	})
}

func (tc *TumblrClient) clearListedDMBlock(ctx context.Context, conversationID string, listBlockRevision uint64) {
	if tc == nil || tc.connector == nil || tc.connector.Bridge == nil || !validRemoteID(conversationID) {
		return
	}
	portalKey := tc.portalKey(conversationID)
	portal, err := tc.connector.Bridge.GetExistingPortalByKey(ctx, portalKey)
	if err != nil || portal == nil || portal.MXID == "" || !portal.UserBlocked {
		return
	}
	owner, peer, targetErr := tc.blockTarget(portal)
	if targetErr != nil || tc.dmBlockRevision.Load() != listBlockRevision {
		return
	}
	tc.invalidateBlockedBlogCache()
	tc.applyDMBlockState(portalKey, owner, peer, portal.MXID, listBlockRevision, false)
}

func (tc *TumblrClient) invalidateBlockedBlogCache() {
	tc.dmBlockCacheEpoch.Add(1)
}

func (tc *TumblrClient) blockedBlogUUIDs(ctx context.Context, client *tumblr.Client, owner string, fresh bool) (map[string]bool, uint64, error) {
	select {
	case tc.dmBlockListSem <- struct{}{}:
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}
	defer func() { <-tc.dmBlockListSem }()
	revision := tc.dmBlockRevision.Load()
	epoch := tc.dmBlockCacheEpoch.Load()
	if !fresh && tc.dmBlockList != nil && tc.dmBlockListRevision == revision && tc.dmBlockListEpoch == epoch && time.Since(tc.dmBlockListTime) < time.Hour {
		return tc.dmBlockList, revision, nil
	}
	blogs, err := client.ListBlockedBlogs(ctx, owner)
	if err != nil {
		return nil, revision, err
	}
	blocked := make(map[string]bool, len(blogs))
	for _, blog := range blogs {
		blocked[blog.UUID] = true
	}
	if tc.dmBlockRevision.Load() == revision && tc.dmBlockCacheEpoch.Load() == epoch {
		tc.dmBlockList, tc.dmBlockListTime, tc.dmBlockListRevision, tc.dmBlockListEpoch = blocked, time.Now(), revision, epoch
	}
	return blocked, revision, nil
}
