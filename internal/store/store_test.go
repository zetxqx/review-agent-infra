package store

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	reviewv1 "github.com/zetxqx/review-agent-infra/gen/go/review/v1"
)

func runStoreSuite(t *testing.T, s Store, advanceClock func(time.Duration)) {
	t.Helper()
	ctx := context.Background()

	evA := &reviewv1.ReviewEvent{
		EventId:     "deliv-1",
		EventKind:   reviewv1.EventKind_EVENT_KIND_REVIEW,
		Repo:        "llm-d/llm-d-router",
		PrNumber:    42,
		BaseSha:     "base1",
		HeadSha:     "shaA",
		TriggerType: reviewv1.TriggerType_TRIGGER_TYPE_AUTO,
	}
	runA, inserted, err := s.EnqueueOrSupersede(ctx, evA, 20*time.Second)
	if err != nil || !inserted || runA == uuid.Nil {
		t.Fatalf("enqueue A failed: id=%v inserted=%v err=%v", runA, inserted, err)
	}

	if _, dupInserted, err := s.EnqueueOrSupersede(ctx, evA, 20*time.Second); err != nil || dupInserted {
		t.Fatalf("duplicate delivery should be ignored: inserted=%v err=%v", dupInserted, err)
	}

	evADupDiffDelivery := &reviewv1.ReviewEvent{
		EventId:     "deliv-2",
		EventKind:   reviewv1.EventKind_EVENT_KIND_REVIEW,
		Repo:        "llm-d/llm-d-router",
		PrNumber:    42,
		BaseSha:     "base1",
		HeadSha:     "shaA",
		TriggerType: reviewv1.TriggerType_TRIGGER_TYPE_AUTO,
	}
	if _, dup2, err := s.EnqueueOrSupersede(ctx, evADupDiffDelivery, 20*time.Second); err != nil || dup2 {
		t.Fatalf("duplicate active SHA should not insert second row: inserted=%v err=%v", dup2, err)
	}

	if rec, err := s.ClaimNextRun(ctx, "w1", 30*time.Second); err != nil || rec != nil {
		t.Fatalf("expected nil claim inside debounce window, got %+v err=%v", rec, err)
	}

	reqCodex := "codex"
	evB := &reviewv1.ReviewEvent{
		EventId:          "deliv-3",
		EventKind:        reviewv1.EventKind_EVENT_KIND_REVIEW,
		Repo:             "llm-d/llm-d-router",
		PrNumber:         42,
		BaseSha:          "base1",
		HeadSha:          "shaB",
		TriggerType:      reviewv1.TriggerType_TRIGGER_TYPE_MANUAL_COMMAND,
		ForceRerunSeq:    9001,
		RequestedHarness: &reqCodex,
	}
	runB, insertedB, err := s.EnqueueOrSupersede(ctx, evB, 5*time.Second)
	if err != nil || !insertedB || runB == uuid.Nil {
		t.Fatalf("enqueue B failed: %v %v", insertedB, err)
	}

	advanceClock(6 * time.Second)
	claimed, err := s.ClaimNextRun(ctx, "w1", 30*time.Second)
	if err != nil || claimed == nil || claimed.ID != runB {
		t.Fatalf("expected run B claimed after debounce, got %+v err=%v", claimed, err)
	}
	if claimed.RequestedHarness == nil || *claimed.RequestedHarness != "codex" {
		t.Fatalf("expected requested harness codex, got %v", claimed.RequestedHarness)
	}

	if ok, err := s.SetHarnessProfile(ctx, runB, "w1", "codex"); err != nil || !ok {
		t.Fatalf("set harness profile failed: ok=%v err=%v", ok, err)
	}
	if ok, err := s.RenewLease(ctx, runB, "w1", 30*time.Second); err != nil || !ok {
		t.Fatalf("renew lease failed: ok=%v err=%v", ok, err)
	}
	if ok, err := s.RenewLease(ctx, runB, "other-worker", 30*time.Second); err != nil || ok {
		t.Fatalf("wrong worker should not renew lease: ok=%v err=%v", ok, err)
	}

	if ok, err := s.ReleaseLeaseToQueued(ctx, runB, "w1"); err != nil || !ok {
		t.Fatalf("release lease to queued failed: ok=%v err=%v", ok, err)
	}
	reclaimed, err := s.ClaimNextRun(ctx, "w2", 10*time.Second)
	if err != nil || reclaimed == nil || reclaimed.ID != runB || reclaimed.Attempt != 0 {
		t.Fatalf("graceful release must preserve attempt=0, got %+v err=%v", reclaimed, err)
	}

	advanceClock(15 * time.Second)
	expiredTakeover1, err := s.ClaimNextRun(ctx, "w3", 10*time.Second)
	if err != nil || expiredTakeover1 == nil || expiredTakeover1.ID != runB || expiredTakeover1.Attempt != 1 {
		t.Fatalf("expired lease claim expected attempt=1, got %+v err=%v", expiredTakeover1, err)
	}

	finalFailed, err := s.RecordErrorOrRequeue(ctx, runB, "w3", "transient err", time.Second)
	if err != nil || finalFailed {
		t.Fatalf("expected requeue at attempt 1, got finalFailed=%v err=%v", finalFailed, err)
	}

	advanceClock(2 * time.Second)
	attempt2, err := s.ClaimNextRun(ctx, "w4", 10*time.Second)
	if err != nil || attempt2 == nil || attempt2.ID != runB || attempt2.Attempt != 2 {
		t.Fatalf("expected attempt=2 claim, got %+v err=%v", attempt2, err)
	}
	if ok, err := s.MarkPublishing(ctx, runB, "w4"); err != nil || !ok {
		t.Fatalf("mark publishing failed: ok=%v err=%v", ok, err)
	}

	if err := s.SavePublishedFingerprints(ctx, "llm-d/llm-d-router", 42, runB, "codex", []PublishedItem{
		{Fingerprint: "fp-inline-1", Category: "concurrency", CommentID: 777},
		{Fingerprint: "fp-summary-1", Category: "security", CommentID: 0},
	}); err != nil {
		t.Fatalf("save published fingerprints failed: %v", err)
	}
	unseen, err := s.FilterUnseenFingerprints(ctx, "llm-d/llm-d-router", 42, []string{"fp-inline-1", "fp-summary-1", "fp-new", "fp-new"})
	if err != nil || !slices.Equal(unseen, []string{"fp-new"}) {
		t.Fatalf("unexpected unseen fingerprints: %v err=%v", unseen, err)
	}

	if ok, err := s.MarkDoneIfActive(ctx, runB, "w4"); err != nil || !ok {
		t.Fatalf("mark done failed: ok=%v err=%v", ok, err)
	}

	if err := s.RecordHarnessExecution(ctx, HarnessExecutionRecord{
		RunID:             runB,
		ShardIndex:        0,
		Attempt:           2,
		Role:              "primary",
		HarnessProfile:    "codex",
		HarnessVersion:    "1.0.0",
		Status:            "ok",
		NormalizerPath:    "deterministic",
		FindingsRaw:       2,
		FindingsPublished: 2,
		Requests:          5,
		PromptTokens:      1000,
		CachedTokens:      600,
		CompletionTokens:  200,
		DurationMs:        4000,
		Report:            &reviewv1.ReviewReport{Summary: "ok"},
	}); err != nil {
		t.Fatalf("record execution failed: %v", err)
	}

	targets, err := s.ListOpenPRCommentsForFeedback(ctx, 24*time.Hour)
	if err != nil || len(targets) != 1 || targets[0].CommentID != 777 {
		t.Fatalf("expected 1 open PR feedback comment target, got %+v err=%v", targets, err)
	}
	if err := s.UpsertFeedback(ctx, FeedbackUpdate{
		Repo:                 "llm-d/llm-d-router",
		PRNumber:             42,
		CommentID:            777,
		ThumbsUp:             2,
		ThumbsDown:           0,
		ResolvedInNextCommit: true,
	}); err != nil {
		t.Fatalf("upsert feedback failed: %v", err)
	}

	rows, err := s.QueryHarnessScorecard(ctx, 24*time.Hour)
	if err != nil || len(rows) != 1 || rows[0].HarnessProfile != "codex" || rows[0].Resolved != 1 || rows[0].CacheHitRatio != 0.6 {
		t.Fatalf("unexpected scorecard rows: %+v err=%v", rows, err)
	}

	evBackToA := &reviewv1.ReviewEvent{
		EventId:     "deliv-4",
		EventKind:   reviewv1.EventKind_EVENT_KIND_REVIEW,
		Repo:        "llm-d/llm-d-router",
		PrNumber:    42,
		BaseSha:     "base1",
		HeadSha:     "shaA",
		TriggerType: reviewv1.TriggerType_TRIGGER_TYPE_AUTO,
	}
	runA2, reinserted, err := s.EnqueueOrSupersede(ctx, evBackToA, 0)
	if err != nil || !reinserted || runA2 == runA {
		t.Fatalf("expected force-push back to superseded SHA allowed: id=%v ok=%v err=%v", runA2, reinserted, err)
	}
	if err := s.SupersedeAll(ctx, "llm-d/llm-d-router", 42, "deliv-close"); err != nil {
		t.Fatalf("supersede all failed: %v", err)
	}
	if rec, err := s.ClaimNextRun(ctx, "w5", 10*time.Second); err != nil || rec != nil {
		t.Fatalf("expected closed PR queue empty, got %+v err=%v", rec, err)
	}
}

func TestInMemoryStoreWorkflowAndConcurrency(t *testing.T) {
	s := NewInMemoryStore()
	now := time.Now().UTC()
	var mu sync.Mutex
	s.SetClock(func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	})
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	runStoreSuite(t, s, advance)

	s2 := NewInMemoryStore()
	ctx := context.Background()
	for i := range 5 {
		_, _, err := s2.EnqueueOrSupersede(ctx, &reviewv1.ReviewEvent{
			EventId:     uuid.NewString(),
			EventKind:   reviewv1.EventKind_EVENT_KIND_REVIEW,
			Repo:        "llm-d/llm-d",
			PrNumber:    int32(100 + i),
			BaseSha:     "b",
			HeadSha:     "h",
			TriggerType: reviewv1.TriggerType_TRIGGER_TYPE_AUTO,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
	}

	var claimMu sync.Mutex
	// key: claimed run UUID string; value: true when claimed
	claimedIDs := make(map[string]bool)
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for {
				rec, err := s2.ClaimNextRun(ctx, uuid.NewString(), time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if rec == nil {
					return
				}
				claimMu.Lock()
				if claimedIDs[rec.ID.String()] {
					t.Errorf("double claim on %s by worker %d", rec.ID, idx)
				}
				claimedIDs[rec.ID.String()] = true
				claimMu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	if len(claimedIDs) != 5 {
		t.Fatalf("expected 5 unique claims, got %d", len(claimedIDs))
	}
}

func TestInMemoryStoreRetentionTTLAndCaps(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	s := NewInMemoryStoreWithConfig(MemoryRetentionConfig{
		PruneInterval:   time.Minute,
		DeliveryTTL:     10 * time.Minute,
		MaxDeliveries:   3,
		TerminalRunTTL:  30 * time.Minute,
		MaxTerminalRuns: 2,
		FingerprintTTL:  30 * time.Minute,
		MaxFingerprints: 3,
		FeedbackTTL:     30 * time.Minute,
		MaxFeedback:     2,
		ExecutionTTL:    30 * time.Minute,
		MaxExecutions:   2,
	})
	s.SetClock(clock)

	for i := range 5 {
		id, inserted, err := s.EnqueueOrSupersede(ctx, &reviewv1.ReviewEvent{
			EventId:     uuid.NewString(),
			EventKind:   reviewv1.EventKind_EVENT_KIND_REVIEW,
			Repo:        "llm-d/router",
			PrNumber:    int32(i + 1),
			BaseSha:     "b0",
			HeadSha:     "h0",
			PrBody:      "large PR body",
			TriggerType: reviewv1.TriggerType_TRIGGER_TYPE_AUTO,
		}, 0)
		if err != nil || !inserted || id == uuid.Nil {
			t.Fatalf("enqueue #%d failed: id=%v inserted=%v err=%v", i, id, inserted, err)
		}
	}
	if len(s.deliveries) != 3 {
		t.Fatalf("expected deliveries capped at 3, got %d", len(s.deliveries))
	}

	activeQueuedID, ok, err := s.EnqueueOrSupersede(ctx, &reviewv1.ReviewEvent{
		EventId:     "deliv-active-queued",
		EventKind:   reviewv1.EventKind_EVENT_KIND_REVIEW,
		Repo:        "llm-d/router",
		PrNumber:    999,
		BaseSha:     "b0",
		HeadSha:     "h999",
		PrBody:      "keep active queued body",
		TriggerType: reviewv1.TriggerType_TRIGGER_TYPE_AUTO,
	}, time.Hour)
	if err != nil || !ok {
		t.Fatalf("enqueue active queued run failed: ok=%v err=%v", ok, err)
	}

	var doneIDs []uuid.UUID
	for i := range 4 {
		rec, err := s.ClaimNextRun(ctx, "w1", time.Hour)
		if err != nil || rec == nil {
			t.Fatalf("claim #%d failed: rec=%v err=%v", i, rec, err)
		}
		if rec.PRBody != "large PR body" {
			t.Fatalf("expected PRBody intact on claimed run, got %q", rec.PRBody)
		}
		if ok, err := s.MarkPublishing(ctx, rec.ID, "w1"); err != nil || !ok {
			t.Fatalf("mark publishing #%d failed: ok=%v err=%v", i, ok, err)
		}
		if err := s.SavePublishedFingerprints(ctx, rec.Repo, rec.PRNumber, rec.ID, "openhands", []PublishedItem{
			{Fingerprint: "fp-" + rec.ID.String(), Category: "correctness", CommentID: int64(100 + i)},
		}); err != nil {
			t.Fatalf("save fingerprints #%d failed: %v", i, err)
		}
		if ok, err := s.MarkDoneIfActive(ctx, rec.ID, "w1"); err != nil || !ok {
			t.Fatalf("mark done #%d failed: ok=%v err=%v", i, ok, err)
		}
		if err := s.RecordHarnessExecution(ctx, HarnessExecutionRecord{
			RunID:             rec.ID,
			ShardIndex:        0,
			Attempt:           0,
			Role:              "primary",
			HarnessProfile:    "openhands",
			FindingsPublished: 1,
			PromptTokens:      100,
			CompletionTokens:  20,
			DurationMs:        500,
			Report:            &reviewv1.ReviewReport{Summary: "drop me"},
		}); err != nil {
			t.Fatalf("record execution #%d failed: %v", i, err)
		}
		doneIDs = append(doneIDs, rec.ID)
	}

	activeRunning, err := s.ClaimNextRun(ctx, "w-active", time.Hour)
	if err != nil || activeRunning == nil {
		t.Fatalf("expected 5th run still claimable: rec=%v err=%v", activeRunning, err)
	}

	if s.terminalRuns != 2 {
		t.Fatalf("expected terminalRuns capped at 2, got %d", s.terminalRuns)
	}
	if _, exists := s.runs[doneIDs[0]]; exists {
		t.Fatalf("expected oldest terminal run evicted")
	}
	if _, exists := s.runs[doneIDs[1]]; exists {
		t.Fatalf("expected second oldest terminal run evicted")
	}
	for _, keepID := range []uuid.UUID{doneIDs[2], doneIDs[3], activeRunning.ID, activeQueuedID} {
		if _, exists := s.runs[keepID]; !exists {
			t.Fatalf("expected run %s retained", keepID)
		}
	}
	if s.runs[doneIDs[3]].rec.PRBody != "" {
		t.Fatalf("expected terminal run PRBody cleared, got %q", s.runs[doneIDs[3]].rec.PRBody)
	}
	if len(s.runOrder) != 2 {
		t.Fatalf("expected runOrder compacted to 2 active runs, got %d", len(s.runOrder))
	}
	if len(s.fingerprints) != 3 {
		t.Fatalf("expected fingerprints capped at 3, got %d", len(s.fingerprints))
	}
	if len(s.feedback) != 2 {
		t.Fatalf("expected feedback capped at 2, got %d", len(s.feedback))
	}
	if len(s.executions) != 2 {
		t.Fatalf("expected executions capped at 2, got %d", len(s.executions))
	}
	for _, ex := range s.executions {
		if ex.rec.Report != nil {
			t.Fatalf("expected stored execution Report cleared to bound memory")
		}
	}

	advance(40 * time.Minute)
	s.Prune()

	if len(s.deliveries) != 0 {
		t.Fatalf("expected all expired deliveries pruned, got %d", len(s.deliveries))
	}
	if s.terminalRuns != 0 {
		t.Fatalf("expected all expired terminal runs pruned, got %d", s.terminalRuns)
	}
	if len(s.runs) != 2 {
		t.Fatalf("expected 2 active runs preserved past terminal TTL, got %d", len(s.runs))
	}
	if len(s.fingerprints) != 0 || len(s.feedback) != 0 || len(s.executions) != 0 {
		t.Fatalf("expected expired fingerprints/feedback/executions empty, got %d/%d/%d", len(s.fingerprints), len(s.feedback), len(s.executions))
	}

	if ok, err := s.ReleaseLeaseToQueued(ctx, activeRunning.ID, "w-active"); err != nil || !ok {
		t.Fatalf("release active run failed: ok=%v err=%v", ok, err)
	}
	reclaimed, err := s.ClaimNextRun(ctx, "w-retry", time.Hour)
	if err != nil || reclaimed == nil || reclaimed.ID != activeRunning.ID || reclaimed.PRBody != "large PR body" {
		t.Fatalf("expected PRBody preserved across requeue, got %+v err=%v", reclaimed, err)
	}
}

func TestInMemoryStoreAutomaticTTLPruneAndReusedDeliveryID(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	s := NewInMemoryStoreWithConfig(MemoryRetentionConfig{
		DeliveryTTL:    5 * time.Minute,
		TerminalRunTTL: 10 * time.Minute,
	})
	s.SetClock(func() time.Time { return now })

	ev := &reviewv1.ReviewEvent{
		EventId:     "deliv-repeat",
		EventKind:   reviewv1.EventKind_EVENT_KIND_REVIEW,
		Repo:        "llm-d/router",
		PrNumber:    7,
		BaseSha:     "b1",
		HeadSha:     "h1",
		TriggerType: reviewv1.TriggerType_TRIGGER_TYPE_AUTO,
	}
	id1, inserted, err := s.EnqueueOrSupersede(ctx, ev, 0)
	if err != nil || !inserted {
		t.Fatalf("first enqueue failed: %v %v", inserted, err)
	}
	rec, err := s.ClaimNextRun(ctx, "w1", time.Minute)
	if err != nil || rec == nil || rec.ID != id1 {
		t.Fatalf("claim failed: %v %v", rec, err)
	}
	if ok, err := s.MarkDoneIfActive(ctx, id1, "w1"); err != nil || !ok {
		t.Fatalf("mark done failed: %v %v", ok, err)
	}

	now = now.Add(11 * time.Minute)
	id2, inserted2, err := s.EnqueueOrSupersede(ctx, ev, 0)
	if err != nil || !inserted2 || id2 == id1 {
		t.Fatalf("expected delivery and terminal run automatically pruned after TTL, got id=%v inserted=%v err=%v", id2, inserted2, err)
	}
}

func TestInMemoryStoreRetentionConcurrency(t *testing.T) {
	ctx := context.Background()
	s := NewInMemoryStoreWithConfig(MemoryRetentionConfig{
		PruneInterval:   time.Millisecond,
		DeliveryTTL:     time.Hour,
		MaxDeliveries:   16,
		TerminalRunTTL:  time.Hour,
		MaxTerminalRuns: 8,
		FingerprintTTL:  time.Hour,
		MaxFingerprints: 16,
		FeedbackTTL:     time.Hour,
		MaxFeedback:     8,
		ExecutionTTL:    time.Hour,
		MaxExecutions:   8,
	})

	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 25 {
				pr := int32(worker*100 + i)
				id, ok, err := s.EnqueueOrSupersede(ctx, &reviewv1.ReviewEvent{
					EventId:     uuid.NewString(),
					EventKind:   reviewv1.EventKind_EVENT_KIND_REVIEW,
					Repo:        "llm-d/router",
					PrNumber:    pr,
					BaseSha:     "b",
					HeadSha:     "h",
					TriggerType: reviewv1.TriggerType_TRIGGER_TYPE_AUTO,
				}, 0)
				if err != nil || !ok {
					t.Errorf("enqueue failed: ok=%v err=%v", ok, err)
					return
				}
				rec, err := s.ClaimNextRun(ctx, "w", time.Minute)
				if err != nil {
					t.Errorf("claim failed: %v", err)
					return
				}
				if rec != nil {
					_ = s.SavePublishedFingerprints(ctx, rec.Repo, rec.PRNumber, rec.ID, "openhands", []PublishedItem{
						{Fingerprint: id.String(), Category: "correctness", CommentID: int64(pr + 1)},
					})
					_, _ = s.MarkDoneIfActive(ctx, rec.ID, "w")
					_ = s.RecordHarnessExecution(ctx, HarnessExecutionRecord{
						RunID:          rec.ID,
						Role:           "primary",
						HarnessProfile: "openhands",
						Report:         &reviewv1.ReviewReport{Summary: "x"},
					})
				}
			}
		}(g)
	}
	wg.Wait()
	s.Prune()

	if len(s.deliveries) > 16 || s.terminalRuns > 8 || len(s.fingerprints) > 16 || len(s.feedback) > 8 || len(s.executions) > 8 {
		t.Fatalf("caps violated after concurrent load: deliveries=%d terminalRuns=%d fps=%d feedback=%d execs=%d",
			len(s.deliveries), s.terminalRuns, len(s.fingerprints), len(s.feedback), len(s.executions))
	}
}
