package store

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	reviewv1 "github.com/zetxqx/review-agent-infra/gen/go/review/v1"
)

var _ Store = (*InMemoryStore)(nil)

const (
	defaultPruneInterval   = 5 * time.Minute
	defaultDeliveryTTL     = 24 * time.Hour
	defaultMaxDeliveries   = 10000
	defaultTerminalRunTTL  = 7 * 24 * time.Hour
	defaultMaxTerminalRuns = 2000
	defaultFingerprintTTL  = 7 * 24 * time.Hour
	defaultMaxFingerprints = 50000
	defaultFeedbackTTL     = 7 * 24 * time.Hour
	defaultMaxFeedback     = 10000
	defaultExecutionTTL    = 7 * 24 * time.Hour
	defaultMaxExecutions   = 5000
)

type MemoryRetentionConfig struct {
	PruneInterval   time.Duration
	DeliveryTTL     time.Duration
	MaxDeliveries   int
	TerminalRunTTL  time.Duration
	MaxTerminalRuns int
	FingerprintTTL  time.Duration
	MaxFingerprints int
	FeedbackTTL     time.Duration
	MaxFeedback     int
	ExecutionTTL    time.Duration
	MaxExecutions   int
}

func normalizeRetentionConfig(cfg MemoryRetentionConfig) MemoryRetentionConfig {
	if cfg.PruneInterval <= 0 {
		cfg.PruneInterval = defaultPruneInterval
	}
	if cfg.DeliveryTTL <= 0 {
		cfg.DeliveryTTL = defaultDeliveryTTL
	}
	if cfg.MaxDeliveries <= 0 {
		cfg.MaxDeliveries = defaultMaxDeliveries
	}
	if cfg.TerminalRunTTL <= 0 {
		cfg.TerminalRunTTL = defaultTerminalRunTTL
	}
	if cfg.MaxTerminalRuns <= 0 {
		cfg.MaxTerminalRuns = defaultMaxTerminalRuns
	}
	if cfg.FingerprintTTL <= 0 {
		cfg.FingerprintTTL = defaultFingerprintTTL
	}
	if cfg.MaxFingerprints <= 0 {
		cfg.MaxFingerprints = defaultMaxFingerprints
	}
	if cfg.FeedbackTTL <= 0 {
		cfg.FeedbackTTL = defaultFeedbackTTL
	}
	if cfg.MaxFeedback <= 0 {
		cfg.MaxFeedback = defaultMaxFeedback
	}
	if cfg.ExecutionTTL <= 0 {
		cfg.ExecutionTTL = defaultExecutionTTL
	}
	if cfg.MaxExecutions <= 0 {
		cfg.MaxExecutions = defaultMaxExecutions
	}
	minTTL := min(cfg.DeliveryTTL, cfg.TerminalRunTTL, cfg.FingerprintTTL, cfg.FeedbackTTL, cfg.ExecutionTTL)
	if cfg.PruneInterval > minTTL {
		cfg.PruneInterval = minTTL
	}
	return cfg
}

type timedStamp struct {
	at  time.Time
	seq uint64
}

type storedRun struct {
	rec *RunRecord
	seq uint64
}

type execKey struct {
	runID   uuid.UUID
	shard   int
	attempt int
	role    string
	profile string
}

type storedExecution struct {
	rec       HarnessExecutionRecord
	createdAt time.Time
	seq       uint64
}

type storedFeedback struct {
	target    CommentTarget
	thumbsUp  int
	thumbsDn  int
	resolved  bool
	updatedAt time.Time
	seq       uint64
}

type InMemoryStore struct {
	mu           sync.Mutex
	now          func() time.Time
	cfg          MemoryRetentionConfig
	lastPrune    time.Time
	seq          uint64
	terminalRuns int

	// key: webhook delivery_id; value: recorded timestamp and insertion sequence
	deliveries map[string]timedStamp
	runs       map[uuid.UUID]*storedRun
	runOrder   []uuid.UUID
	// key: "repo\x00pr\x00fingerprint"; value: saved timestamp and insertion sequence
	fingerprints map[string]timedStamp
	// key: "repo\x00pr\x00commentID"; value: stored feedback row
	feedback   map[string]*storedFeedback
	executions map[execKey]*storedExecution
}

func NewInMemoryStore() *InMemoryStore {
	return NewInMemoryStoreWithConfig(MemoryRetentionConfig{})
}

func NewInMemoryStoreWithConfig(cfg MemoryRetentionConfig) *InMemoryStore {
	return &InMemoryStore{
		now: time.Now,
		cfg: normalizeRetentionConfig(cfg),
		// key: webhook delivery_id; value: recorded timestamp and insertion sequence
		deliveries: make(map[string]timedStamp),
		runs:       make(map[uuid.UUID]*storedRun),
		// key: "repo\x00pr\x00fingerprint"; value: saved timestamp and insertion sequence
		fingerprints: make(map[string]timedStamp),
		// key: "repo\x00pr\x00commentID"; value: stored feedback row
		feedback:   make(map[string]*storedFeedback),
		executions: make(map[execKey]*storedExecution),
	}
}

func (s *InMemoryStore) SetClock(fn func() time.Time) {
	if fn == nil {
		fn = time.Now
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = fn
}

func (s *InMemoryStore) Prune() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneAllLocked(s.now())
}

func (s *InMemoryStore) nextSeq() uint64 {
	s.seq++
	return s.seq
}

func isTerminalStatus(status string) bool {
	return status == StatusDone || status == StatusSuperseded || status == StatusFailed
}

func (s *InMemoryStore) setRunStatusLocked(sr *storedRun, status string, ts time.Time) {
	wasTerminal := isTerminalStatus(sr.rec.Status)
	nowTerminal := isTerminalStatus(status)
	sr.rec.Status = status
	sr.rec.UpdatedAt = ts
	sr.seq = s.nextSeq()
	if nowTerminal && !wasTerminal {
		sr.rec.PRBody = ""
		s.terminalRuns++
	} else if !nowTerminal && wasTerminal {
		s.terminalRuns--
	}
}

func (s *InMemoryStore) maybePruneLocked(ts time.Time) {
	if s.lastPrune.IsZero() || ts.Before(s.lastPrune) {
		s.lastPrune = ts
		return
	}
	if ts.Sub(s.lastPrune) >= s.cfg.PruneInterval {
		s.pruneAllLocked(ts)
	}
}

func (s *InMemoryStore) pruneAllLocked(ts time.Time) {
	s.lastPrune = ts
	pruneTimedMap(s.deliveries, ts.Add(-s.cfg.DeliveryTTL), s.cfg.MaxDeliveries)
	s.pruneRunsLocked(ts)
	s.compactRunOrderLocked()
	pruneTimedMap(s.fingerprints, ts.Add(-s.cfg.FingerprintTTL), s.cfg.MaxFingerprints)
	s.pruneFeedbackLocked(ts)
	s.pruneExecutionsLocked(ts)
}

func (s *InMemoryStore) enforceCapsLocked(ts time.Time) {
	if len(s.deliveries) > s.cfg.MaxDeliveries {
		pruneTimedMap(s.deliveries, ts.Add(-s.cfg.DeliveryTTL), s.cfg.MaxDeliveries)
	}
	if s.terminalRuns > s.cfg.MaxTerminalRuns {
		s.pruneRunsLocked(ts)
		s.compactRunOrderLocked()
	}
	if len(s.fingerprints) > s.cfg.MaxFingerprints {
		pruneTimedMap(s.fingerprints, ts.Add(-s.cfg.FingerprintTTL), s.cfg.MaxFingerprints)
	}
	if len(s.feedback) > s.cfg.MaxFeedback {
		s.pruneFeedbackLocked(ts)
	}
	if len(s.executions) > s.cfg.MaxExecutions {
		s.pruneExecutionsLocked(ts)
	}
}

// m key: entry identifier; value: timestamp and insertion sequence.
func pruneTimedMap(m map[string]timedStamp, cutoff time.Time, maxEntries int) {
	for k, v := range m {
		if !v.at.After(cutoff) {
			delete(m, k)
		}
	}
	if maxEntries <= 0 || len(m) <= maxEntries {
		return
	}
	type kv struct {
		key string
		ts  timedStamp
	}
	items := make([]kv, 0, len(m))
	for k, v := range m {
		items = append(items, kv{key: k, ts: v})
	}
	slices.SortFunc(items, func(a, b kv) int {
		if c := a.ts.at.Compare(b.ts.at); c != 0 {
			return c
		}
		return cmp.Compare(a.ts.seq, b.ts.seq)
	})
	excess := len(items) - maxEntries
	for i := range excess {
		delete(m, items[i].key)
	}
}

func (s *InMemoryStore) pruneRunsLocked(ts time.Time) {
	cutoff := ts.Add(-s.cfg.TerminalRunTTL)
	type runAge struct {
		id        uuid.UUID
		updatedAt time.Time
		seq       uint64
	}
	var keptTerminal []runAge
	for id, sr := range s.runs {
		if !isTerminalStatus(sr.rec.Status) {
			continue
		}
		if !sr.rec.UpdatedAt.After(cutoff) {
			delete(s.runs, id)
			s.terminalRuns--
			continue
		}
		keptTerminal = append(keptTerminal, runAge{
			id:        id,
			updatedAt: sr.rec.UpdatedAt,
			seq:       sr.seq,
		})
	}
	if s.cfg.MaxTerminalRuns > 0 && len(keptTerminal) > s.cfg.MaxTerminalRuns {
		slices.SortFunc(keptTerminal, func(a, b runAge) int {
			if c := a.updatedAt.Compare(b.updatedAt); c != 0 {
				return c
			}
			return cmp.Compare(a.seq, b.seq)
		})
		excess := len(keptTerminal) - s.cfg.MaxTerminalRuns
		for i := range excess {
			delete(s.runs, keptTerminal[i].id)
			s.terminalRuns--
		}
	}
}

func (s *InMemoryStore) compactRunOrderLocked() {
	kept := s.runOrder[:0]
	for _, id := range s.runOrder {
		sr := s.runs[id]
		if sr != nil && !isTerminalStatus(sr.rec.Status) {
			kept = append(kept, id)
		}
	}
	clear(s.runOrder[len(kept):])
	if cap(kept) > 64 && len(kept)*4 <= cap(kept) {
		shrunk := make([]uuid.UUID, len(kept))
		copy(shrunk, kept)
		kept = shrunk
	}
	s.runOrder = kept
}

func (s *InMemoryStore) pruneFeedbackLocked(ts time.Time) {
	cutoff := ts.Add(-s.cfg.FeedbackTTL)
	for k, fb := range s.feedback {
		sr := s.runs[fb.target.RunID]
		if !fb.updatedAt.After(cutoff) || (sr != nil && (sr.rec.Status == StatusSuperseded || sr.rec.Status == StatusFailed)) {
			delete(s.feedback, k)
		}
	}
	if s.cfg.MaxFeedback <= 0 || len(s.feedback) <= s.cfg.MaxFeedback {
		return
	}
	type fbAge struct {
		key       string
		updatedAt time.Time
		seq       uint64
	}
	items := make([]fbAge, 0, len(s.feedback))
	for k, fb := range s.feedback {
		items = append(items, fbAge{key: k, updatedAt: fb.updatedAt, seq: fb.seq})
	}
	slices.SortFunc(items, func(a, b fbAge) int {
		if c := a.updatedAt.Compare(b.updatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.seq, b.seq)
	})
	excess := len(items) - s.cfg.MaxFeedback
	for i := range excess {
		delete(s.feedback, items[i].key)
	}
}

func (s *InMemoryStore) pruneExecutionsLocked(ts time.Time) {
	cutoff := ts.Add(-s.cfg.ExecutionTTL)
	for k, ex := range s.executions {
		if !ex.createdAt.After(cutoff) {
			delete(s.executions, k)
		}
	}
	if s.cfg.MaxExecutions <= 0 || len(s.executions) <= s.cfg.MaxExecutions {
		return
	}
	type exAge struct {
		key       execKey
		createdAt time.Time
		seq       uint64
	}
	items := make([]exAge, 0, len(s.executions))
	for k, ex := range s.executions {
		items = append(items, exAge{key: k, createdAt: ex.createdAt, seq: ex.seq})
	}
	slices.SortFunc(items, func(a, b exAge) int {
		if c := a.createdAt.Compare(b.createdAt); c != 0 {
			return c
		}
		return cmp.Compare(a.seq, b.seq)
	})
	excess := len(items) - s.cfg.MaxExecutions
	for i := range excess {
		delete(s.executions, items[i].key)
	}
}

func fpKey(repo string, pr int, fp string) string {
	return fmt.Sprintf("%s\x00%d\x00%s", repo, pr, fp)
}

func fbKey(repo string, pr int, commentID int64) string {
	return fmt.Sprintf("%s\x00%d\x00%d", repo, pr, commentID)
}

func cloneRun(r *RunRecord) *RunRecord {
	cp := *r
	if r.RequestedHarness != nil {
		v := *r.RequestedHarness
		cp.RequestedHarness = &v
	}
	if r.HarnessProfile != nil {
		v := *r.HarnessProfile
		cp.HarnessProfile = &v
	}
	if r.WorkerID != nil {
		v := *r.WorkerID
		cp.WorkerID = &v
	}
	if r.LeaseExpiresAt != nil {
		v := *r.LeaseExpiresAt
		cp.LeaseExpiresAt = &v
	}
	if r.ErrorReason != nil {
		v := *r.ErrorReason
		cp.ErrorReason = &v
	}
	return &cp
}

func (s *InMemoryStore) SupersedeAll(_ context.Context, repo string, prNumber int, deliveryID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.now()
	s.maybePruneLocked(ts)
	if deliveryID != "" {
		if _, seen := s.deliveries[deliveryID]; seen {
			return nil
		}
		s.deliveries[deliveryID] = timedStamp{at: ts, seq: s.nextSeq()}
	}
	supersededAny := false
	for _, id := range s.runOrder {
		sr := s.runs[id]
		if sr == nil {
			continue
		}
		r := sr.rec
		if r.Repo == repo && r.PRNumber == prNumber && !isTerminalStatus(r.Status) {
			r.WorkerID = nil
			r.LeaseExpiresAt = nil
			s.setRunStatusLocked(sr, StatusSuperseded, ts)
			supersededAny = true
		}
	}
	if supersededAny {
		s.compactRunOrderLocked()
	}
	s.enforceCapsLocked(ts)
	return nil
}

func (s *InMemoryStore) EnqueueOrSupersede(_ context.Context, ev *reviewv1.ReviewEvent, debounce time.Duration) (uuid.UUID, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.now()
	s.maybePruneLocked(ts)
	if ev.EventId != "" {
		if _, seen := s.deliveries[ev.EventId]; seen {
			return uuid.Nil, false, nil
		}
		s.deliveries[ev.EventId] = timedStamp{at: ts, seq: s.nextSeq()}
	}
	trig := triggerTypeString(ev.TriggerType)
	prNum := int(ev.PrNumber)

	supersededAny := false
	for _, id := range s.runOrder {
		sr := s.runs[id]
		if sr == nil {
			continue
		}
		r := sr.rec
		if r.Repo != ev.Repo || r.PRNumber != prNum || isTerminalStatus(r.Status) {
			continue
		}
		if r.BaseSHA == ev.BaseSha && r.HeadSHA == ev.HeadSha && r.TriggerType == trig && r.ForceRerunSeq == ev.ForceRerunSeq {
			continue
		}
		r.WorkerID = nil
		r.LeaseExpiresAt = nil
		s.setRunStatusLocked(sr, StatusSuperseded, ts)
		supersededAny = true
	}
	if supersededAny {
		s.compactRunOrderLocked()
	}

	for _, sr := range s.runs {
		r := sr.rec
		if r.Repo == ev.Repo && r.PRNumber == prNum && r.BaseSHA == ev.BaseSha &&
			r.HeadSHA == ev.HeadSha && r.TriggerType == trig && r.ForceRerunSeq == ev.ForceRerunSeq &&
			r.Status != StatusSuperseded && r.Status != StatusFailed {
			s.enforceCapsLocked(ts)
			return uuid.Nil, false, nil
		}
	}

	var reqHarness *string
	if ev.RequestedHarness != nil && *ev.RequestedHarness != "" {
		v := *ev.RequestedHarness
		reqHarness = &v
	}
	id := uuid.New()
	s.runs[id] = &storedRun{
		rec: &RunRecord{
			ID:               id,
			Repo:             ev.Repo,
			PRNumber:         prNum,
			PRTitle:          ev.PrTitle,
			PRBody:           ev.PrBody,
			BaseSHA:          ev.BaseSha,
			HeadSHA:          ev.HeadSha,
			TriggerType:      trig,
			ForceRerunSeq:    ev.ForceRerunSeq,
			RequestedHarness: reqHarness,
			Status:           StatusQueued,
			DebounceUntil:    ts.Add(debounce),
			MaxRetries:       2,
			CreatedAt:        ts,
			UpdatedAt:        ts,
		},
		seq: s.nextSeq(),
	}
	s.runOrder = append(s.runOrder, id)
	s.enforceCapsLocked(ts)
	return id, true, nil
}

func (s *InMemoryStore) hasActivePRRunLocked(repo string, pr int) bool {
	for _, id := range s.runOrder {
		sr := s.runs[id]
		if sr == nil {
			continue
		}
		r := sr.rec
		if r.Repo == repo && r.PRNumber == pr && (r.Status == StatusRunning || r.Status == StatusPublishing) {
			return true
		}
	}
	return false
}

func (s *InMemoryStore) ClaimNextRun(_ context.Context, workerID string, leaseTTL time.Duration) (*RunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.now()
	s.maybePruneLocked(ts)
	hasTerminalInOrder := false
	var claimed *RunRecord
	for _, id := range s.runOrder {
		sr := s.runs[id]
		if sr == nil || isTerminalStatus(sr.rec.Status) {
			hasTerminalInOrder = true
			continue
		}
		r := sr.rec
		queuedReady := r.Status == StatusQueued && !r.DebounceUntil.After(ts) && !s.hasActivePRRunLocked(r.Repo, r.PRNumber)
		expiredLease := (r.Status == StatusRunning || r.Status == StatusPublishing) && r.LeaseExpiresAt != nil && r.LeaseExpiresAt.Before(ts)
		if !queuedReady && !expiredLease {
			continue
		}
		if expiredLease && r.Attempt >= r.MaxRetries {
			reason := "lease expired max retries"
			r.ErrorReason = &reason
			r.WorkerID = nil
			r.LeaseExpiresAt = nil
			s.setRunStatusLocked(sr, StatusFailed, ts)
			hasTerminalInOrder = true
			continue
		}
		if expiredLease {
			r.Attempt++
		}
		w := workerID
		exp := ts.Add(leaseTTL)
		r.WorkerID = &w
		r.LeaseExpiresAt = &exp
		s.setRunStatusLocked(sr, StatusRunning, ts)
		claimed = cloneRun(r)
		break
	}
	if hasTerminalInOrder {
		s.compactRunOrderLocked()
		s.enforceCapsLocked(ts)
	}
	return claimed, nil
}

func isActiveWorkerRun(sr *storedRun, workerID string) bool {
	return sr != nil && sr.rec.WorkerID != nil && *sr.rec.WorkerID == workerID &&
		(sr.rec.Status == StatusRunning || sr.rec.Status == StatusPublishing)
}

func (s *InMemoryStore) RenewLease(_ context.Context, runID uuid.UUID, workerID string, leaseTTL time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sr := s.runs[runID]
	if !isActiveWorkerRun(sr, workerID) {
		return false, nil
	}
	ts := s.now()
	exp := ts.Add(leaseTTL)
	sr.rec.LeaseExpiresAt = &exp
	sr.rec.UpdatedAt = ts
	return true, nil
}

func (s *InMemoryStore) SetHarnessProfile(_ context.Context, runID uuid.UUID, workerID, profile string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sr := s.runs[runID]
	if !isActiveWorkerRun(sr, workerID) {
		return false, nil
	}
	p := profile
	sr.rec.HarnessProfile = &p
	sr.rec.UpdatedAt = s.now()
	return true, nil
}

func (s *InMemoryStore) MarkPublishing(_ context.Context, runID uuid.UUID, workerID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sr := s.runs[runID]
	if !isActiveWorkerRun(sr, workerID) {
		return false, nil
	}
	s.setRunStatusLocked(sr, StatusPublishing, s.now())
	return true, nil
}

func (s *InMemoryStore) MarkSuperseded(_ context.Context, runID uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.now()
	sr := s.runs[runID]
	if sr != nil && !isTerminalStatus(sr.rec.Status) {
		sr.rec.WorkerID = nil
		sr.rec.LeaseExpiresAt = nil
		s.setRunStatusLocked(sr, StatusSuperseded, ts)
		s.compactRunOrderLocked()
		s.enforceCapsLocked(ts)
	}
	return nil
}

func (s *InMemoryStore) MarkDoneIfActive(_ context.Context, runID uuid.UUID, workerID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.now()
	sr := s.runs[runID]
	if !isActiveWorkerRun(sr, workerID) {
		return false, nil
	}
	sr.rec.WorkerID = nil
	sr.rec.LeaseExpiresAt = nil
	s.setRunStatusLocked(sr, StatusDone, ts)
	s.compactRunOrderLocked()
	s.enforceCapsLocked(ts)
	return true, nil
}

func (s *InMemoryStore) ReleaseLeaseToQueued(_ context.Context, runID uuid.UUID, workerID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sr := s.runs[runID]
	if !isActiveWorkerRun(sr, workerID) {
		return false, nil
	}
	ts := s.now()
	sr.rec.WorkerID = nil
	sr.rec.LeaseExpiresAt = nil
	sr.rec.DebounceUntil = ts
	s.setRunStatusLocked(sr, StatusQueued, ts)
	return true, nil
}

func (s *InMemoryStore) RecordErrorOrRequeue(_ context.Context, runID uuid.UUID, workerID, errReason string, requeueDelay time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sr := s.runs[runID]
	if !isActiveWorkerRun(sr, workerID) {
		return false, nil
	}
	ts := s.now()
	reason := errReason
	sr.rec.ErrorReason = &reason
	sr.rec.WorkerID = nil
	sr.rec.LeaseExpiresAt = nil
	if sr.rec.Attempt >= sr.rec.MaxRetries {
		s.setRunStatusLocked(sr, StatusFailed, ts)
		s.compactRunOrderLocked()
		s.enforceCapsLocked(ts)
		return true, nil
	}
	sr.rec.Attempt++
	sr.rec.DebounceUntil = ts.Add(requeueDelay)
	s.setRunStatusLocked(sr, StatusQueued, ts)
	return false, nil
}

func (s *InMemoryStore) FilterUnseenFingerprints(_ context.Context, repo string, prNumber int, candidates []string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maybePruneLocked(s.now())
	// key: fingerprint seen in this slice; value: true
	dedup := make(map[string]bool, len(candidates))
	out := make([]string, 0, len(candidates))
	for _, fp := range candidates {
		if fp == "" || dedup[fp] {
			continue
		}
		if _, exists := s.fingerprints[fpKey(repo, prNumber, fp)]; exists {
			continue
		}
		dedup[fp] = true
		out = append(out, fp)
	}
	return out, nil
}

func (s *InMemoryStore) SavePublishedFingerprints(_ context.Context, repo string, prNumber int, runID uuid.UUID, harnessProfile string, items []PublishedItem) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.now()
	s.maybePruneLocked(ts)
	for _, item := range items {
		k := fpKey(repo, prNumber, item.Fingerprint)
		s.fingerprints[k] = timedStamp{at: ts, seq: s.nextSeq()}
		if item.CommentID > 0 {
			fk := fbKey(repo, prNumber, item.CommentID)
			if _, exists := s.feedback[fk]; !exists {
				s.feedback[fk] = &storedFeedback{
					target: CommentTarget{
						Repo:           repo,
						PRNumber:       prNumber,
						CommentID:      item.CommentID,
						RunID:          runID,
						HarnessProfile: harnessProfile,
						Fingerprint:    item.Fingerprint,
						Category:       item.Category,
					},
					updatedAt: ts,
					seq:       s.nextSeq(),
				}
			}
		}
	}
	s.enforceCapsLocked(ts)
	return nil
}

func (s *InMemoryStore) RecordHarnessExecution(_ context.Context, exec HarnessExecutionRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.now()
	s.maybePruneLocked(ts)
	exec.Report = nil
	k := execKey{
		runID:   exec.RunID,
		shard:   exec.ShardIndex,
		attempt: exec.Attempt,
		role:    exec.Role,
		profile: exec.HarnessProfile,
	}
	s.executions[k] = &storedExecution{
		rec:       exec,
		createdAt: ts,
		seq:       s.nextSeq(),
	}
	s.enforceCapsLocked(ts)
	return nil
}

func (s *InMemoryStore) ListOpenPRCommentsForFeedback(_ context.Context, since time.Duration) ([]CommentTarget, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.now()
	s.maybePruneLocked(ts)
	cutoff := ts.Add(-since)
	var out []CommentTarget
	for _, fb := range s.feedback {
		sr := s.runs[fb.target.RunID]
		if fb.updatedAt.After(cutoff) && sr != nil && sr.rec.Status == StatusDone {
			out = append(out, fb.target)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CommentID < out[j].CommentID
	})
	return out, nil
}

func (s *InMemoryStore) UpsertFeedback(_ context.Context, fb FeedbackUpdate) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.now()
	s.maybePruneLocked(ts)
	row, ok := s.feedback[fbKey(fb.Repo, fb.PRNumber, fb.CommentID)]
	if !ok {
		return nil
	}
	row.thumbsUp = fb.ThumbsUp
	row.thumbsDn = fb.ThumbsDown
	row.resolved = row.resolved || fb.ResolvedInNextCommit
	row.updatedAt = ts
	row.seq = s.nextSeq()
	return nil
}

func (s *InMemoryStore) QueryHarnessScorecard(_ context.Context, window time.Duration) ([]ScorecardRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.now()
	s.maybePruneLocked(ts)
	cutoff := ts.Add(-window)

	type aggEx struct {
		// key: run ID string; value: true when counted
		runs      map[string]bool
		published int64
		prompt    int64
		cached    int64
		totalTok  int64
		durations []int64
	}
	// key: harness profile name; value: execution accumulator
	byProfile := make(map[string]*aggEx)
	for _, ex := range s.executions {
		if ex.rec.Role != "primary" || !ex.createdAt.After(cutoff) {
			continue
		}
		a := byProfile[ex.rec.HarnessProfile]
		if a == nil {
			a = &aggEx{
				// key: run ID string; value: true when counted
				runs: make(map[string]bool),
			}
			byProfile[ex.rec.HarnessProfile] = a
		}
		a.runs[ex.rec.RunID.String()] = true
		a.published += int64(ex.rec.FindingsPublished)
		a.prompt += ex.rec.PromptTokens
		a.cached += ex.rec.CachedTokens
		a.totalTok += ex.rec.PromptTokens + ex.rec.CompletionTokens
		a.durations = append(a.durations, ex.rec.DurationMs)
	}

	type aggFB struct {
		up       int64
		down     int64
		resolved int64
	}
	// key: harness profile name; value: feedback accumulator
	fbByProfile := make(map[string]*aggFB)
	for _, fb := range s.feedback {
		if !fb.updatedAt.After(cutoff) {
			continue
		}
		f := fbByProfile[fb.target.HarnessProfile]
		if f == nil {
			f = &aggFB{}
			fbByProfile[fb.target.HarnessProfile] = f
		}
		f.up += int64(fb.thumbsUp)
		f.down += int64(fb.thumbsDn)
		if fb.resolved {
			f.resolved++
		}
	}

	rows := make([]ScorecardRow, 0, len(byProfile))
	for prof, ex := range byProfile {
		slices.Sort(ex.durations)
		var p50 float64
		if len(ex.durations) > 0 {
			mid := len(ex.durations) / 2
			if len(ex.durations)%2 == 1 {
				p50 = float64(ex.durations[mid])
			} else {
				p50 = float64(ex.durations[mid-1]+ex.durations[mid]) / 2.0
			}
		}
		var cacheRatio float64
		if ex.prompt > 0 {
			cacheRatio = float64(int64(float64(ex.cached)*1000/float64(ex.prompt)+0.5)) / 1000
		}
		fb := fbByProfile[prof]
		var up, dn, resolved int64
		if fb != nil {
			up, dn, resolved = fb.up, fb.down, fb.resolved
		}
		var rpm float64
		if ex.totalTok > 0 {
			rpm = float64(int64(1e6*float64(resolved)/float64(ex.totalTok)*100+0.5)) / 100
		}
		rows = append(rows, ScorecardRow{
			HarnessProfile:           prof,
			Runs:                     int64(len(ex.runs)),
			FindingsPublished:        ex.published,
			TotalTokens:              ex.totalTok,
			CacheHitRatio:            cacheRatio,
			P50DurationMs:            p50,
			ThumbsUp:                 up,
			ThumbsDown:               dn,
			Resolved:                 resolved,
			ResolvedPerMillionTokens: rpm,
		})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].ResolvedPerMillionTokens != rows[j].ResolvedPerMillionTokens {
			return rows[i].ResolvedPerMillionTokens > rows[j].ResolvedPerMillionTokens
		}
		if rows[i].FindingsPublished != rows[j].FindingsPublished {
			return rows[i].FindingsPublished > rows[j].FindingsPublished
		}
		return rows[i].HarnessProfile < rows[j].HarnessProfile
	})
	return rows, nil
}
