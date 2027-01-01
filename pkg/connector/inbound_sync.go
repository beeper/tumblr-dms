package connector

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/beeper/tumblr-dms/pkg/connector/tumblrdb"
	"github.com/beeper/tumblr-dms/pkg/tumblr"
	"github.com/beeper/tumblr-dms/pkg/tumblrid"
)

const (
	tumblrReconciliationInterval         = 5 * time.Minute
	tumblrDeletionReconciliationInterval = 5 * time.Minute
	tumblrDeletionReconciliationStart    = 30 * time.Second
	tumblrConversationHeadProbeDefault   = 30 * time.Second
	tumblrConversationHeadProbeIdle      = time.Minute
	tumblrConversationHeadProbeHotWindow = 5 * time.Minute
	tumblrJobPollInterval                = 2 * time.Second
	tumblrJobRetryBase                   = 2 * time.Second
	tumblrJobRetryMax                    = 5 * time.Minute
	tumblrRateLimitCooldown              = 5 * time.Minute
	tumblrBackfillRearmMaxRetries        = 3
)

var (
	errTumblrConversationJobSuperseded = errors.New("tumblr conversation job was superseded")
	errTumblrRateLimited               = errors.New("tumblr is rate limiting this login")
)

func (tc *TumblrClient) ensureInboundSyncStarted(generation *connectionGeneration) {
	if generation == nil {
		return
	}
	generation.inboundOnce.Do(func() {
		tc.startInboundSync(generation)
	})
	tc.wakeInboundSync()
}

func (tc *TumblrClient) startInboundSync(generation *connectionGeneration) {
	if tc == nil || generation == nil || !tc.isCurrentGeneration(generation) ||
		tc.connector == nil || tc.connector.DB == nil || tc.userLogin == nil {
		return
	}
	tc.inboundLock.Lock()
	if tc.inboundGeneration == generation.id {
		tc.inboundLock.Unlock()
		return
	}
	tc.inboundGeneration = generation.id
	tc.inboundWake = make(chan struct{}, 1)
	wake := tc.inboundWake
	generation.wg.Add(1)
	tc.inboundLock.Unlock()
	go tc.inboundSyncLoop(generation, wake)
}

func (tc *TumblrClient) wakeInboundSync() {
	if tc == nil {
		return
	}
	tc.inboundLock.Lock()
	wake := tc.inboundWake
	tc.inboundLock.Unlock()
	if wake == nil {
		return
	}
	select {
	case wake <- struct{}{}:
	default:
	}
}

func (tc *TumblrClient) enqueueConversationSync(ctx context.Context, conversationID string) error {
	if !validRemoteID(conversationID) {
		return fmt.Errorf("tumblr conversation ID is invalid")
	}
	if tc == nil || tc.connector == nil || tc.connector.DB == nil || tc.userLogin == nil {
		return fmt.Errorf("tumblr durable sync database is unavailable")
	}
	if err := tc.putLiveConversationJob(ctx, conversationID); err != nil {
		return fmt.Errorf("failed to persist Tumblr conversation sync job: %w", err)
	}
	tc.wakeInboundSync()
	return nil
}

// putLiveConversationJob serializes new remote evidence with delete handling.
// A push or reconciliation fetch must not clear or replace a deletion job while
// another process is using that job to mutate the portal graph.
func (tc *TumblrClient) putLiveConversationJob(ctx context.Context, conversationID string) error {
	lockCtx, releaseSubmission, err := tc.acquireOutboundSubmissionLock(ctx)
	if err != nil {
		return err
	}
	defer releaseSubmission()
	return tc.connector.DB.Jobs.PutLiveConversation(lockCtx, tc.userLogin.ID, conversationID)
}

func (tc *TumblrClient) inboundSyncLoop(generation *connectionGeneration, wake <-chan struct{}) {
	defer generation.wg.Done()
	defer func() {
		tc.inboundLock.Lock()
		if tc.inboundGeneration == generation.id {
			tc.inboundGeneration = 0
			tc.inboundWake = nil
		}
		tc.inboundLock.Unlock()
	}()
	ctx := generation.ctx
	if log := tc.log(); log != nil {
		log.Info().Msg("Started durable Tumblr inbound sync")
		defer log.Info().Msg("Stopped durable Tumblr inbound sync")
	}

	poll := time.NewTicker(tumblrJobPollInterval)
	defer poll.Stop()
	reconcile := time.NewTimer(0)
	defer reconcile.Stop()
	headProbe := time.NewTimer(tumblrConversationHeadProbeDefault)
	defer headProbe.Stop()
	observedHeads := make(map[string]string)
	headProbeHotUntil := time.Time{}
	headProbeFailures := 0
	backfillRearmFailures := 0
	deletionReconcile := time.NewTimer(jitterDuration(
		tumblrDeletionReconciliationStart,
		tumblrDeletionReconciliationStart,
	))
	defer deletionReconcile.Stop()
	for {
		if err := tc.processDueConversationJobs(ctx, 0); err != nil && ctx.Err() == nil {
			if log := tc.log(); log != nil {
				log.Warn().Err(err).Msg("Durable Tumblr inbound sync pass failed")
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-poll.C:
		case <-headProbe.C:
			if remaining := tc.rateLimitRemaining(); remaining > 0 {
				headProbeFailures++
				if headProbeFailures >= tumblrSyncFailedThreshold {
					tc.setRemoteUnavailable(generation, errTumblrRateLimited)
				}
				headProbe.Reset(remaining)
				continue
			}
			latestModifiedTS, changed, err := tc.probeChangedConversationHeads(ctx, observedHeads)
			tc.noteRateLimit(err)
			now := time.Now()
			nextProbe := tumblrConversationHeadProbeIdle
			if err != nil {
				headProbeHotUntil = time.Time{}
				if tumblr.IsForbidden(err) {
					tc.setRemoteForbidden(generation, err)
				} else if !tumblr.IsAuthError(err) && ctx.Err() == nil {
					headProbeFailures++
					if headProbeFailures >= tumblrSyncFailedThreshold {
						if tumblr.IsNotFound(err) && tc.failIfSelectedBlogUnavailable(ctx, generation) {
							return
						}
						tc.setRemoteUnavailable(generation, err)
					}
				}
				if ctx.Err() == nil {
					if log := tc.log(); log != nil {
						withTumblrErrorBody(log.Warn().Err(err), err).Msg("Tumblr conversation head probe failed")
					}
				}
			} else {
				headProbeFailures = 0
				tc.setRemoteUnavailable(generation, nil)
				if !tc.remoteForbidden.Load() {
					if tc.backfillRearmPending.CompareAndSwap(true, false) {
						if tc.rearmPausedBackfillTasks(ctx, generation) {
							backfillRearmFailures = 0
						} else if ctx.Err() != nil || !tc.isCurrentGeneration(generation) {
							tc.backfillRearmPending.Store(true)
						} else {
							backfillRearmFailures++
							if backfillRearmFailures < tumblrBackfillRearmMaxRetries {
								tc.backfillRearmPending.Store(true)
							}
						}
					} else {
						backfillRearmFailures = 0
					}
				}
				tc.setRemoteForbidden(generation, nil)
				if changed {
					headProbeHotUntil = now.Add(tumblrConversationHeadProbeHotWindow)
				}
				if now.Before(headProbeHotUntil) {
					nextProbe = tumblrConversationHeadProbeDelay(now, latestModifiedTS)
					if nextProbe >= tumblrConversationHeadProbeIdle {
						headProbeHotUntil = time.Time{}
					}
				}
			}
			headProbe.Reset(nextProbe)
		case <-reconcile.C:
			if remaining := tc.rateLimitRemaining(); remaining > 0 {
				reconcile.Reset(remaining)
				continue
			}
			if tc.remoteForbidden.Load() {
				reconcile.Reset(jitterDuration(tumblrReconciliationInterval, tumblrReconciliationInterval/5))
				continue
			}
			if err := tc.reconcileConversationHead(ctx); err != nil && ctx.Err() == nil {
				tc.noteRateLimit(err)
				if log := tc.log(); log != nil {
					withTumblrErrorBody(log.Warn().Err(err), err).Msg("Tumblr conversation reconciliation failed")
				}
			}
			reconcile.Reset(jitterDuration(tumblrReconciliationInterval, tumblrReconciliationInterval/5))
		case <-deletionReconcile.C:
			if remaining := tc.rateLimitRemaining(); remaining > 0 {
				deletionReconcile.Reset(remaining)
				continue
			}
			if tc.remoteForbidden.Load() {
				deletionReconcile.Reset(jitterDuration(
					tumblrDeletionReconciliationInterval,
					tumblrDeletionReconciliationInterval/5,
				))
				continue
			}
			if err := tc.reconcileConversationDeletions(ctx); err != nil && ctx.Err() == nil {
				tc.noteRateLimit(err)
				if log := tc.log(); log != nil {
					withTumblrErrorBody(log.Warn().Err(err), err).Msg("Tumblr conversation deletion reconciliation failed")
				}
			}
			clear(observedHeads)
			deletionReconcile.Reset(jitterDuration(
				tumblrDeletionReconciliationInterval,
				tumblrDeletionReconciliationInterval/5,
			))
		}
	}
}

func tumblrConversationHeadProbeDelay(now time.Time, latestModifiedTS int64) time.Duration {
	if latestModifiedTS <= 0 {
		return tumblrConversationHeadProbeDefault
	}
	age := now.Sub(time.Unix(latestModifiedTS, 0))
	switch {
	case age < 30*time.Second:
		return 2 * time.Second
	case age < time.Minute:
		return 5 * time.Second
	case age < 2*time.Minute:
		return 10 * time.Second
	case age < 5*time.Minute:
		return 30 * time.Second
	default:
		return time.Minute
	}
}

func (tc *TumblrClient) probeChangedConversationHeads(ctx context.Context, observedHeads map[string]string) (int64, bool, error) {
	if err := tc.requireLoggedIn(); err != nil {
		return 0, false, err
	}
	meta, err := tc.validatedLoginMetadata()
	if err != nil {
		return 0, false, err
	}
	client, err := tc.tumblrClient()
	if err != nil {
		return 0, false, err
	}
	// The official client polls one server-sized first page without a limit.
	listBlockRevision := tc.dmBlockRevision.Load()
	resp, err := client.ListConversations(ctx, meta.SelectedBlogUUID, 0)
	if err != nil {
		return 0, false, tc.handleRemoteError(err)
	}
	tc.logUnknownConversationListShape(resp)

	latestModifiedTS := int64(0)
	queued := false
	nextObservedHeads := make(map[string]string, len(resp.Conversations))
	for _, conversation := range resp.Conversations {
		latestModifiedTS = max(latestModifiedTS, conversation.LastModifiedTimestamp)
		if !validRemoteID(conversation.ID) {
			tc.logInvalidConversationID(conversation)
			continue
		}
		tc.clearListedDMBlock(ctx, conversation.ID, listBlockRevision)
		tc.bridgeListedReadReceipt(ctx, conversation)
		headMessageID := conversationPageHeadMessageID(conversation.Messages.Data)
		if !validRemoteID(headMessageID) {
			continue
		}
		if observedHeads[conversation.ID] == headMessageID {
			nextObservedHeads[conversation.ID] = headMessageID
			continue
		}
		changed, queueErr := tc.queueChangedConversationHead(ctx, conversation.ID, headMessageID)
		if queueErr != nil {
			return latestModifiedTS, queued, queueErr
		}
		nextObservedHeads[conversation.ID] = headMessageID
		if changed {
			queued = true
		}
	}
	if queued {
		tc.wakeInboundSync()
	}
	clear(observedHeads)
	for conversationID, headMessageID := range nextObservedHeads {
		observedHeads[conversationID] = headMessageID
	}
	return latestModifiedTS, queued, nil
}

// queueChangedConversationHead checks the completed boundary and any existing
// durable work under the same submission fence used by the sync worker. This
// keeps the fast probe from superseding an in-flight job on every poll.
func (tc *TumblrClient) queueChangedConversationHead(ctx context.Context, conversationID, headMessageID string) (bool, error) {
	lockCtx, releaseSubmission, err := tc.acquireOutboundSubmissionLock(ctx)
	if err != nil {
		return false, err
	}
	defer releaseSubmission()

	state, err := tc.connector.DB.ConversationSync.Get(lockCtx, tc.userLogin.ID, conversationID)
	if err != nil {
		return false, err
	}
	job, err := tc.connector.DB.Jobs.Get(lockCtx, tc.userLogin.ID, conversationID)
	if err != nil {
		return false, err
	}
	if job != nil && job.DeleteRoomID != "" {
		return true, tc.connector.DB.Jobs.PutLiveConversation(lockCtx, tc.userLogin.ID, conversationID)
	}
	if job != nil {
		return false, nil
	}
	if state != nil && state.CompletedHeadMessageID == headMessageID {
		return false, nil
	}
	return true, tc.connector.DB.Jobs.PutLiveConversation(lockCtx, tc.userLogin.ID, conversationID)
}

func (tc *TumblrClient) bridgeListedReadReceipt(ctx context.Context, conversation tumblr.Conversation) {
	if conversation.LastReadTimestamp <= 0 || tc.readReceiptAlreadyBridged(conversation) {
		return
	}
	headMessageID := conversationPageHeadMessageID(conversation.Messages.Data)
	if !validRemoteID(headMessageID) {
		return
	}
	portalKey := tc.portalKey(conversation.ID)
	head, err := tc.connector.Bridge.DB.Message.GetFirstPartByID(ctx, portalKey.Receiver, tumblrid.MakeMessageID(headMessageID))
	if err != nil || head == nil {
		return
	}
	portal, err := tc.connector.Bridge.GetExistingPortalByKey(ctx, portalKey)
	if err != nil || portal == nil || portal.MXID == "" {
		return
	}
	readReceipt := tc.readReceiptEventFromConversation(conversation, portalKey, time.Now())
	if readReceipt == nil {
		return
	}
	if err = remoteEventQueueError(tc.queueRemoteEvent(readReceipt), "tumblr read receipt"); err != nil {
		if log := tc.log(); log != nil {
			log.Warn().Err(err).
				Str("conversation_id_hash", logIdentifierHash(conversation.ID)).
				Msg("Failed to bridge Tumblr read state from conversation list")
		}
		return
	}
	tc.markReadReceiptBridged(conversation)
}

func (tc *TumblrClient) processDueConversationJobs(ctx context.Context, limit int) error {
	if tc == nil || tc.connector == nil || tc.connector.DB == nil || tc.userLogin == nil {
		return fmt.Errorf("tumblr durable sync database is unavailable")
	}
	if !tc.inboundProcessLock.TryLock() {
		// The job is already durable. The active owner will pick it up on this
		// pass, so a canceled generation never waits behind unrelated remote I/O.
		return nil
	}
	defer tc.inboundProcessLock.Unlock()

	processed := 0
	for ctx.Err() == nil && (limit <= 0 || processed < limit) {
		if tc.rateLimitRemaining() > 0 || tc.remoteForbidden.Load() {
			return nil
		}
		job, err := tc.connector.DB.Jobs.GetNextDue(ctx, tc.userLogin.ID, time.Now())
		if err != nil {
			return err
		}
		if job == nil {
			return nil
		}
		processed++
		if err = tc.processSelectedConversationJob(ctx, job); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (tc *TumblrClient) processSelectedConversationJob(
	ctx context.Context,
	selected *tumblrdb.ConversationJob,
) error {
	err := tc.processSelectedConversationJobWithBlockCheck(ctx, selected)
	var check *conversationBlockCheck
	if !errors.As(err, &check) {
		return err
	}
	client, err := tc.tumblrClient()
	if err == nil {
		var blocked map[string]bool
		var revision uint64
		blocked, revision, err = tc.blockedBlogUUIDs(ctx, client, check.owner, true)
		check.blocked = blocked[check.peer]
		check.revision = revision
	}
	check.err = tc.handleRemoteError(err)
	err = tc.processSelectedConversationJobWithBlockCheck(context.WithValue(ctx, conversationBlockCheckKey{}, check), selected)
	if err == nil && check.err == nil && check.blocked {
		tc.applyDMBlockState(check.portalKey, check.owner, check.peer, check.roomID, check.revision, true)
	}
	return err
}

func (tc *TumblrClient) processSelectedConversationJobWithBlockCheck(
	ctx context.Context,
	selected *tumblrdb.ConversationJob,
) error {
	if selected == nil {
		return nil
	}
	lockCtx, releaseSubmission, err := tc.acquireOutboundSubmissionLock(ctx)
	if err != nil {
		return err
	}
	defer func() { releaseSubmission() }()

	// A second process may have selected the same row before this process won
	// the submission fence. Only the exact still-due revision may be handled or
	// acknowledged by this owner.
	job, err := tc.connector.DB.Jobs.Get(lockCtx, tc.userLogin.ID, selected.ConversationID)
	if err != nil {
		return err
	}
	if job == nil || job.Revision != selected.Revision || job.NextAttemptAt.After(time.Now()) {
		tc.wakeInboundSync()
		return nil
	}

	if job.DeleteRoomID != "" {
		err = tc.resumeRemoteConversationDeleteWithSubmissionLock(lockCtx, job.ConversationID, job.Revision)
	} else {
		var delivery *conversationDelivery
		delivery, err = tc.syncConversationByIDWithSubmissionLock(lockCtx, job.ConversationID, job.Revision)
		if err == nil && delivery != nil {
			releaseSubmission()
			releaseSubmission = func() {}
			err = tc.deliverConversation(ctx, delivery)
			var lockErr error
			lockCtx, releaseSubmission, lockErr = tc.acquireOutboundSubmissionLock(ctx)
			if lockErr != nil {
				releaseSubmission = func() {}
				return errors.Join(err, lockErr)
			}
			if err == nil {
				err = tc.commitConversationDeliveryWithSubmissionLock(lockCtx, delivery)
			}
		}
	}
	if errors.Is(err, errTumblrConversationJobSuperseded) {
		tc.wakeInboundSync()
		return nil
	}
	var check *conversationBlockCheck
	if errors.As(err, &check) {
		return err
	}
	if err != nil {
		nextAttempt := time.Now().Add(max(tumblrConversationJobBackoff(job.AttemptCount+1), tc.noteRateLimit(err)))
		changed, markErr := tc.connector.DB.Jobs.MarkRetry(
			lockCtx,
			tc.userLogin.ID,
			job.ConversationID,
			job.Revision,
			nextAttempt,
			classifyConversationJobError(err),
		)
		if markErr != nil {
			return errors.Join(err, markErr)
		}
		if log := tc.log(); log != nil {
			withTumblrErrorBody(log.Warn().Err(err), err).
				Str("conversation_id_hash", logIdentifierHash(job.ConversationID)).
				Int("attempt", job.AttemptCount+1).
				Dur("retry_after", time.Until(nextAttempt)).
				Bool("job_superseded", !changed).
				Msg("Tumblr conversation sync will retry")
		}
		if tumblr.IsAuthError(err) {
			return err
		}
		return nil
	}
	changed, err := tc.connector.DB.Jobs.Delete(
		lockCtx,
		tc.userLogin.ID,
		job.ConversationID,
		job.Revision,
	)
	if err != nil {
		return err
	}
	if !changed {
		tc.wakeInboundSync()
	}
	return nil
}

func (tc *TumblrClient) reconcileConversationHead(ctx context.Context) error {
	if err := tc.requireLoggedIn(); err != nil {
		return err
	}
	meta, err := tc.validatedLoginMetadata()
	if err != nil {
		return err
	}
	client, err := tc.tumblrClient()
	if err != nil {
		return err
	}
	state, err := tc.connector.DB.SyncState.Get(ctx, tc.userLogin.ID)
	if err != nil {
		return err
	}
	previousWatermark := int64(0)
	if state != nil {
		previousWatermark = state.LastRemoteWatermark
	}
	limit := tc.connector.Config.ConversationSyncBatchLimit()
	before := ""
	seenCursors := make(map[string]struct{})
	newWatermark := previousWatermark
	for page := 0; page < maxConversationListPages; page++ {
		listBlockRevision := tc.dmBlockRevision.Load()
		resp, fetchErr := client.ListConversationsBefore(ctx, meta.SelectedBlogUUID, limit, before)
		if fetchErr != nil {
			return tc.handleRemoteError(fetchErr)
		}
		tc.logUnknownConversationListShape(resp)
		pageStrictlyOlderThanWatermark := previousWatermark > 0 && len(resp.Conversations) > 0
		for _, conversation := range resp.Conversations {
			if conversation.LastModifiedTimestamp <= 0 || conversation.LastModifiedTimestamp >= previousWatermark {
				pageStrictlyOlderThanWatermark = false
			}
			if !validRemoteID(conversation.ID) {
				tc.logInvalidConversationID(conversation)
				continue
			}
			tc.clearListedDMBlock(ctx, conversation.ID, listBlockRevision)
			tc.bridgeListedReadReceipt(ctx, conversation)
			if conversation.LastModifiedTimestamp > newWatermark {
				newWatermark = conversation.LastModifiedTimestamp
			}
			if previousWatermark > 0 && conversation.LastModifiedTimestamp > 0 && conversation.LastModifiedTimestamp < previousWatermark {
				continue
			}
			if _, err = tc.queueChangedConversationHead(ctx, conversation.ID, conversationPageHeadMessageID(conversation.Messages.Data)); err != nil {
				return err
			}
		}
		nextBefore, cursorErr := resp.NextBefore()
		if cursorErr != nil {
			return cursorErr
		}
		nextBefore = strings.TrimSpace(nextBefore)
		if nextBefore == "" || pageStrictlyOlderThanWatermark {
			if err = tc.connector.DB.SyncState.SetScanSuccess(ctx, tc.userLogin.ID, newWatermark, time.Now()); err != nil {
				return err
			}
			tc.wakeInboundSync()
			return nil
		}
		if _, duplicate := seenCursors[nextBefore]; duplicate {
			return fmt.Errorf("tumblr conversation reconciliation cursor repeated")
		}
		seenCursors[nextBefore] = struct{}{}
		before = nextBefore
	}
	return fmt.Errorf("tumblr conversation reconciliation exceeded %d pages", maxConversationListPages)
}

func (tc *TumblrClient) reconcileConversationDeletions(ctx context.Context) error {
	if err := tc.requireLoggedIn(); err != nil {
		return err
	}
	if tc == nil || tc.connector == nil || tc.connector.Bridge == nil || tc.connector.Bridge.DB == nil ||
		tc.connector.Bridge.DB.UserPortal == nil || tc.connector.DB == nil || tc.userLogin == nil || tc.userLogin.UserLogin == nil {
		return fmt.Errorf("tumblr deletion reconciliation is unavailable")
	}
	meta, err := tc.validatedLoginMetadata()
	if err != nil {
		return err
	}
	client, err := tc.tumblrClient()
	if err != nil {
		return err
	}

	walkStartedAt := time.Now()
	limit := tc.connector.Config.ConversationSyncBatchLimit()
	before := ""
	seenCursors := make(map[string]struct{})
	remoteConversationIDs := make(map[string]struct{})
	for page := 0; page < maxConversationListPages; page++ {
		listBlockRevision := tc.dmBlockRevision.Load()
		resp, fetchErr := client.ListConversationsBefore(ctx, meta.SelectedBlogUUID, limit, before)
		if fetchErr != nil {
			return tc.handleRemoteError(fetchErr)
		}
		if resp == nil {
			return fmt.Errorf("tumblr conversation list response is missing")
		}
		tc.logUnknownConversationListShape(resp)
		for _, conversation := range resp.Conversations {
			if validRemoteID(conversation.ID) {
				remoteConversationIDs[conversation.ID] = struct{}{}
				tc.clearListedDMBlock(ctx, conversation.ID, listBlockRevision)
			} else {
				tc.logInvalidConversationID(conversation)
			}
		}
		nextBefore, cursorErr := resp.NextBefore()
		if cursorErr != nil {
			return cursorErr
		}
		nextBefore = strings.TrimSpace(nextBefore)
		if nextBefore == "" {
			tc.rememberListedConversations(remoteConversationIDs, walkStartedAt)
			return tc.enqueueMissingConversationChecks(ctx, remoteConversationIDs, walkStartedAt)
		}
		if _, duplicate := seenCursors[nextBefore]; duplicate {
			return fmt.Errorf("tumblr conversation deletion reconciliation cursor repeated")
		}
		seenCursors[nextBefore] = struct{}{}
		before = nextBefore
	}
	return fmt.Errorf("tumblr conversation deletion reconciliation exceeded %d pages", maxConversationListPages)
}

func (tc *TumblrClient) enqueueMissingConversationChecks(
	ctx context.Context,
	remoteConversationIDs map[string]struct{},
	walkStartedAt time.Time,
) error {
	userPortals, err := tc.connector.Bridge.DB.UserPortal.GetAllForLogin(ctx, tc.userLogin.UserLogin)
	if err != nil {
		return fmt.Errorf("failed to load Tumblr portals for deletion reconciliation: %w", err)
	}
	queued := make(map[string]queuedMissingConversation)
	defer func() {
		tc.rememberQueuedMissingConversations(walkStartedAt, queued)
	}()
	for _, userPortal := range userPortals {
		if userPortal == nil {
			continue
		}
		conversationID := tumblrid.ParsePortalID(userPortal.Portal.ID)
		if !validRemoteID(conversationID) || isPendingDMPortalID(conversationID) {
			continue
		}
		if userPortal.Portal != tc.portalKey(conversationID) {
			continue
		}
		if _, present := remoteConversationIDs[conversationID]; present {
			continue
		}
		portal, portalErr := tc.connector.Bridge.GetExistingPortalByKey(ctx, userPortal.Portal)
		if portalErr != nil {
			return fmt.Errorf("failed to load Tumblr portal for deletion reconciliation: %w", portalErr)
		}
		if portal != nil && portal.UserBlocked {
			continue
		}
		// List absence only selects a candidate. The durable job must confirm a
		// direct 404 before it can remove the local room.
		revision, createdAt, putErr := tc.connector.DB.Jobs.Put(ctx, tc.userLogin.ID, conversationID)
		if putErr != nil {
			return fmt.Errorf("failed to persist Tumblr deletion verification job: %w", putErr)
		}
		queued[conversationID] = queuedMissingConversation{revision: revision, createdAt: createdAt}
	}
	if len(queued) > 0 {
		tc.wakeInboundSync()
		if log := tc.log(); log != nil {
			log.Info().Int("conversation_count", len(queued)).
				Msg("Queued Tumblr conversations missing from the complete list for direct verification")
		}
	}
	return nil
}

func tumblrConversationJobBackoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	backoff := tumblrJobRetryBase
	for i := 1; i < attempt && backoff < tumblrJobRetryMax; i++ {
		backoff *= 2
		if backoff > tumblrJobRetryMax {
			backoff = tumblrJobRetryMax
		}
	}
	return jitterDuration(backoff, backoff/2)
}

func jitterDuration(base, spread time.Duration) time.Duration {
	if spread <= 0 {
		return base
	}
	return base - spread + time.Duration(rand.Int64N(int64(spread*2)+1))
}

func classifyConversationJobError(err error) tumblrdb.JobErrorCode {
	if err == nil {
		return ""
	}
	var deferred *outboundReconciliationDeferredError
	if errors.As(err, &deferred) {
		return tumblrdb.JobErrorQueue
	}
	if tumblr.IsAuthError(err) {
		return tumblrdb.JobErrorAuth
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return tumblrdb.JobErrorNetwork
	}
	var remoteErr *tumblr.Error
	if errors.As(err, &remoteErr) {
		switch {
		case remoteErr.StatusCode == http.StatusTooManyRequests:
			return tumblrdb.JobErrorRateLimited
		case remoteErr.StatusCode >= http.StatusInternalServerError:
			return tumblrdb.JobErrorRemote
		default:
			return tumblrdb.JobErrorInvalidResponse
		}
	}
	return tumblrdb.JobErrorUnknown
}

func (tc *TumblrClient) logInvalidConversationID(conversation tumblr.Conversation) {
	if log := tc.log(); log != nil {
		evt := log.Warn()
		if !evt.Enabled() {
			return
		}
		if len(conversation.RawShape) > 0 {
			evt.Strs("payload_shape", conversation.RawShape)
		}
		evt.Msg("Skipping Tumblr conversation without a valid ID")
	}
}

func (tc *TumblrClient) logUnknownConversationListShape(resp *tumblr.ConversationListResponse) {
	if resp == nil || len(resp.UnknownShape) == 0 {
		return
	}
	if log := tc.log(); log != nil {
		log.Warn().
			Strs("response_shape", resp.UnknownShape).
			Msg("Tumblr conversation list response had an unrecognized shape")
	}
}

func (tc *TumblrClient) rateLimitRemaining() time.Duration {
	return time.Until(time.UnixMilli(tc.rateLimitedUntil.Load()))
}

func (tc *TumblrClient) noteRateLimit(err error) time.Duration {
	var remoteErr *tumblr.Error
	if !errors.As(err, &remoteErr) || remoteErr.StatusCode != http.StatusTooManyRequests {
		return 0
	}
	until := time.Now().Add(jitterDuration(tumblrRateLimitCooldown, tumblrRateLimitCooldown/5)).UnixMilli()
	for {
		current := tc.rateLimitedUntil.Load()
		if current >= until {
			return time.Until(time.UnixMilli(current))
		}
		if tc.rateLimitedUntil.CompareAndSwap(current, until) {
			if log := tc.log(); log != nil {
				log.Warn().Dur("pause", time.Until(time.UnixMilli(until))).Msg("Tumblr is rate limiting this login; pausing background sync")
			}
			return time.Until(time.UnixMilli(until))
		}
	}
}
