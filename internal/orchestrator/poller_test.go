package orchestrator

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	reviewv1 "github.com/zetxqx/review-agent-infra/gen/go/review/v1"
	"github.com/zetxqx/review-agent-infra/internal/store"
	"github.com/zetxqx/review-agent-infra/internal/telemetry"
	"github.com/zetxqx/review-agent-infra/pkg/contract"
)

type fakePRPoller struct {
	mu sync.Mutex

	openFn     func(repo string) (contract.PullRequestList, error)
	updatedFn  func(repo string, since time.Time, etag string) (contract.PullRequestList, error)
	commentsFn func(repo string, since time.Time, etag string) (contract.IssueCommentList, error)
	getPRFn    func(repo string, prNumber int) (*contract.PolledPR, error)

	openCalls    int
	updatedCalls int
	commentCalls int
	getPRCalls   int
	lastPRSince  time.Time
	lastPRETag   string
	lastCmtSince time.Time
	lastCmtETag  string
}

func (f *fakePRPoller) ListOpenPullRequests(_ context.Context, repo string) (contract.PullRequestList, error) {
	f.mu.Lock()
	f.openCalls++
	fn := f.openFn
	f.mu.Unlock()
	if fn == nil {
		return contract.PullRequestList{Meta: contract.PollMeta{Remaining: 5000}}, nil
	}
	return fn(repo)
}

func (f *fakePRPoller) ListPullRequestsUpdatedSince(_ context.Context, repo string, since time.Time, etag string) (contract.PullRequestList, error) {
	f.mu.Lock()
	f.updatedCalls++
	f.lastPRSince = since
	f.lastPRETag = etag
	fn := f.updatedFn
	f.mu.Unlock()
	if fn == nil {
		return contract.PullRequestList{Meta: contract.PollMeta{Remaining: 5000, NotModified: true, ETag: etag}}, nil
	}
	return fn(repo, since, etag)
}

func (f *fakePRPoller) ListIssueCommentsSince(_ context.Context, repo string, since time.Time, etag string) (contract.IssueCommentList, error) {
	f.mu.Lock()
	f.commentCalls++
	f.lastCmtSince = since
	f.lastCmtETag = etag
	fn := f.commentsFn
	f.mu.Unlock()
	if fn == nil {
		return contract.IssueCommentList{Meta: contract.PollMeta{Remaining: 5000, NotModified: true, ETag: etag}}, nil
	}
	return fn(repo, since, etag)
}

func (f *fakePRPoller) GetPullRequest(_ context.Context, repo string, prNumber int) (*contract.PolledPR, error) {
	f.mu.Lock()
	f.getPRCalls++
	fn := f.getPRFn
	f.mu.Unlock()
	if fn == nil {
		return nil, errors.New("unexpected GetPullRequest")
	}
	return fn(repo, prNumber)
}

type failingPollStore struct {
	*store.InMemoryStore
	mu              sync.Mutex
	failEnqueue     bool
	failSupersede   bool
	enqueueAttempts int
}

func (s *failingPollStore) EnqueueOrSupersede(ctx context.Context, ev *reviewv1.ReviewEvent, debounce time.Duration) (uuid.UUID, bool, error) {
	s.mu.Lock()
	s.enqueueAttempts++
	shouldFail := s.failEnqueue
	s.mu.Unlock()
	if shouldFail {
		return uuid.Nil, false, errors.New("transient store failure")
	}
	return s.InMemoryStore.EnqueueOrSupersede(ctx, ev, debounce)
}

func (s *failingPollStore) SupersedeAll(ctx context.Context, repo string, prNumber int, deliveryID string) error {
	s.mu.Lock()
	shouldFail := s.failSupersede
	s.mu.Unlock()
	if shouldFail {
		return errors.New("transient supersede failure")
	}
	return s.InMemoryStore.SupersedeAll(ctx, repo, prNumber, deliveryID)
}

func newTestPollerOrchestrator(t *testing.T, st store.Store, cfg Config) (*Orchestrator, *telemetry.Registry) {
	t.Helper()
	tel := telemetry.NewRegistry()
	orch := New(cfg, st, &fakeVCS{}, fakeSandboxFunc(func(context.Context, contract.SandboxSpec) error {
		return nil
	}), newFakeBroker(), tel)
	return orch, tel
}

func TestTriggerPollerBaselineColdStartAndFailedRetry(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	st := store.NewInMemoryStore()
	st.SetClock(func() time.Time { return now })
	orch, tel := newTestPollerOrchestrator(t, st, Config{Now: func() time.Time { return now }})

	attempts := 0
	fake := &fakePRPoller{
		openFn: func(repo string) (contract.PullRequestList, error) {
			attempts++
			if attempts == 1 {
				return contract.PullRequestList{Meta: contract.PollMeta{Remaining: -1}}, errors.New("502 bad gateway")
			}
			return contract.PullRequestList{
				Items: []contract.PolledPR{
					{Repo: repo, Number: 1, State: "open", BaseSHA: "b1", HeadSHA: "h1", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(-time.Minute)},
				},
				Meta: contract.PollMeta{Remaining: 4990, ServerDate: now},
			}, nil
		},
	}

	poller := NewTriggerPoller(orch, fake, []string{"llm-d/router"}, tel)
	if err := poller.PollOnce(ctx); err == nil {
		t.Fatal("expected failed baseline to return error")
	}
	if poller.states["llm-d/router"].initialized {
		t.Fatal("failed baseline must not mark repo initialized")
	}

	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("second baseline attempt failed: %v", err)
	}
	if !poller.states["llm-d/router"].initialized {
		t.Fatal("expected baseline initialized on retry")
	}
	if rec, err := st.ClaimNextRun(ctx, "w1", time.Minute); err != nil || rec != nil {
		t.Fatalf("cold start baseline must emit zero runs, got rec=%+v err=%v", rec, err)
	}
	if got := tel.Render(); !strings.Contains(got, `review_github_ratelimit_remaining 4990`) || !strings.Contains(got, `review_poll_last_success_timestamp_seconds{repo="llm-d/router"}`) {
		t.Fatalf("expected baseline telemetry recorded:\n%s", got)
	}
}

func TestTriggerPollerPRTransitionsRows1To6AndUnchangedLimiterBudget(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	st := store.NewInMemoryStore()
	st.SetClock(func() time.Time { return now })
	orch, tel := newTestPollerOrchestrator(t, st, Config{
		MaxRunsPerRepoWindow:   4,
		MaxRunsPerAuthorWindow: 4,
		RateLimitWindow:        10 * time.Minute,
		DebounceWindow:         0,
		Now:                    func() time.Time { return now },
	})

	phase := 0
	fake := &fakePRPoller{
		openFn: func(repo string) (contract.PullRequestList, error) {
			return contract.PullRequestList{
				Items: []contract.PolledPR{
					{Repo: repo, Number: 10, State: "open", Draft: false, BaseSHA: "b0", HeadSHA: "h10a", Author: "alice", IsMaintainer: true, UpdatedAt: now},
					{Repo: repo, Number: 11, State: "open", Draft: true, BaseSHA: "b0", HeadSHA: "h11a", Author: "alice", IsMaintainer: true, UpdatedAt: now},
					{Repo: repo, Number: 12, State: "open", Draft: false, BaseSHA: "b0", HeadSHA: "h12a", Author: "alice", IsMaintainer: true, UpdatedAt: now},
					{Repo: repo, Number: 13, State: "open", Draft: false, BaseSHA: "b0", HeadSHA: "h13a", Author: "alice", IsMaintainer: true, UpdatedAt: now},
				},
				Meta: contract.PollMeta{Remaining: 4995, ServerDate: now},
			}, nil
		},
		updatedFn: func(repo string, since time.Time, etag string) (contract.PullRequestList, error) {
			switch phase {
			case 1:
				return contract.PullRequestList{
					Items: []contract.PolledPR{
						{Repo: repo, Number: 10, State: "open", Draft: false, BaseSHA: "b0", HeadSHA: "h10a", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(time.Second)},
						{Repo: repo, Number: 11, State: "open", Draft: false, BaseSHA: "b0", HeadSHA: "h11a", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(2 * time.Second)},
						{Repo: repo, Number: 12, State: "open", Draft: true, BaseSHA: "b0", HeadSHA: "h12a", Author: "alice", IsMaintainer: true, Title: "renamed", UpdatedAt: now.Add(3 * time.Second)},
						{Repo: repo, Number: 13, State: "open", Draft: false, BaseSHA: "b_new", HeadSHA: "h13a", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(4 * time.Second)},
						{Repo: repo, Number: 14, State: "open", Draft: false, BaseSHA: "b0", HeadSHA: "h14a", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(5 * time.Second)},
						{Repo: repo, Number: 15, State: "open", Draft: true, BaseSHA: "b0", HeadSHA: "h15a", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(6 * time.Second)},
						{Repo: repo, Number: 16, State: "closed", Draft: false, BaseSHA: "b0", HeadSHA: "h16a", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(7 * time.Second)},
					},
					Meta: contract.PollMeta{Remaining: 4994, ETag: `"e1"`},
				}, nil
			case 2:
				return contract.PullRequestList{
					Items: []contract.PolledPR{
						{Repo: repo, Number: 10, State: "open", Draft: false, BaseSHA: "b0", HeadSHA: "h10b", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(8 * time.Second)},
						{Repo: repo, Number: 12, State: "closed", Draft: true, BaseSHA: "b0", HeadSHA: "h12a", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(9 * time.Second)},
						{Repo: repo, Number: 14, State: "closed", Draft: false, BaseSHA: "b0", HeadSHA: "h14a", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(10 * time.Second)},
						{Repo: repo, Number: 15, State: "open", Draft: false, BaseSHA: "b0", HeadSHA: "h15a", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(10 * time.Second)},
					},
					Meta: contract.PollMeta{Remaining: 4993, ETag: `"e2"`},
				}, nil
			case 3:
				return contract.PullRequestList{
					Items: []contract.PolledPR{
						{Repo: repo, Number: 10, State: "open", Draft: false, BaseSHA: "b0", HeadSHA: "h10a", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(11 * time.Second)},
					},
					Meta: contract.PollMeta{Remaining: 4992, ETag: `"e3"`},
				}, nil
			default:
				return contract.PullRequestList{Meta: contract.PollMeta{NotModified: true, ETag: etag, Remaining: 4992}}, nil
			}
		},
	}

	poller := NewTriggerPoller(orch, fake, []string{"llm-d/router"}, tel)
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("baseline PollOnce: %v", err)
	}

	phase = 1
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("phase 1 PollOnce: %v", err)
	}
	if got := tel.Render(); !strings.Contains(got, `review_poll_events_total{repo="llm-d/router",kind="auto"} 2`) ||
		strings.Contains(got, `review_poll_events_total{repo="llm-d/router",kind="close"}`) {
		t.Fatalf("expected 2 auto events (PR 11 and PR 14) and 0 close events (PR 16 ignored):\n%s", got)
	}
	rec11, err := st.ClaimNextRun(ctx, "w1", time.Minute)
	if err != nil || rec11 == nil || rec11.PRNumber != 11 {
		t.Fatalf("expected PR 11 (draft->ready) claimed first while leaving PR 14 queued, got %+v err=%v", rec11, err)
	}
	_, _ = st.MarkDoneIfActive(ctx, rec11.ID, "w1")

	phase = 2
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("phase 2 PollOnce: %v", err)
	}
	var phase2Claimed []int
	for {
		rec, err := st.ClaimNextRun(ctx, "w1", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if rec == nil {
			break
		}
		phase2Claimed = append(phase2Claimed, rec.PRNumber)
		_, _ = st.MarkDoneIfActive(ctx, rec.ID, "w1")
	}
	if len(phase2Claimed) != 2 || phase2Claimed[0] != 10 || phase2Claimed[1] != 15 {
		t.Fatalf("expected closed PR 14 superseded and PR 10 + PR 15 (row 4 draft->ready) claimed, got %v", phase2Claimed)
	}
	if got := tel.Render(); !strings.Contains(got, `review_poll_events_total{repo="llm-d/router",kind="close"} 2`) {
		t.Fatalf("expected 2 close events recorded:\n%s", got)
	}

	phase = 3
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("phase 3 PollOnce: %v", err)
	}
	if rec, err := st.ClaimNextRun(ctx, "w1", time.Minute); err != nil || rec != nil {
		t.Fatalf("expected 5th run rejected by 4/window limiter, got %+v err=%v", rec, err)
	}
	if !strings.Contains(tel.Render(), `review_rate_limited_total`) {
		t.Fatalf("expected limiter metric when 5th event rejected:\n%s", tel.Render())
	}
}

func TestTriggerPollerReopenAndABASupersedeDedup(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	st := store.NewInMemoryStore()
	st.SetClock(func() time.Time { return now })
	orch, tel := newTestPollerOrchestrator(t, st, Config{DebounceWindow: 0, Now: func() time.Time { return now }})

	var prs []contract.PolledPR
	fake := &fakePRPoller{
		openFn: func(repo string) (contract.PullRequestList, error) {
			return contract.PullRequestList{
				Items: []contract.PolledPR{
					{Repo: repo, Number: 20, State: "open", BaseSHA: "b0", HeadSHA: "shaA", Author: "alice", IsMaintainer: true, UpdatedAt: now},
				},
				Meta: contract.PollMeta{Remaining: 5000, ServerDate: now},
			}, nil
		},
		updatedFn: func(string, time.Time, string) (contract.PullRequestList, error) {
			return contract.PullRequestList{
				Items: prs,
				Meta:  contract.PollMeta{Remaining: 5000},
			}, nil
		},
	}

	poller := NewTriggerPoller(orch, fake, []string{"llm-d/router"}, tel)
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}

	prs = []contract.PolledPR{
		{Repo: "llm-d/router", Number: 20, State: "open", BaseSHA: "b0", HeadSHA: "shaB", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(time.Second)},
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	prs = []contract.PolledPR{
		{Repo: "llm-d/router", Number: 20, State: "open", BaseSHA: "b0", HeadSHA: "shaA", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(2 * time.Second)},
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	rec, err := st.ClaimNextRun(ctx, "w1", time.Minute)
	if err != nil || rec == nil || rec.HeadSHA != "shaA" {
		t.Fatalf("expected revert push A->B->A enqueued when prior run superseded, got %+v err=%v", rec, err)
	}
	if _, err := st.MarkDoneIfActive(ctx, rec.ID, "w1"); err != nil {
		t.Fatal(err)
	}

	prs = []contract.PolledPR{
		{Repo: "llm-d/router", Number: 20, State: "closed", BaseSHA: "b0", HeadSHA: "shaA", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(3 * time.Second)},
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	prs = []contract.PolledPR{
		{Repo: "llm-d/router", Number: 20, State: "open", BaseSHA: "b0", HeadSHA: "shaA", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(4 * time.Second)},
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if recAgain, err := st.ClaimNextRun(ctx, "w1", time.Minute); err != nil || recAgain != nil {
		t.Fatalf("expected reopen with already-done tuple deduplicated, got %+v err=%v", recAgain, err)
	}
}

func TestTriggerPollerTransientHandleEventErrorRetriedNextTick(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	base := store.NewInMemoryStore()
	base.SetClock(func() time.Time { return now })
	st := &failingPollStore{InMemoryStore: base, failEnqueue: true}
	orch, tel := newTestPollerOrchestrator(t, st, Config{DebounceWindow: 0, Now: func() time.Time { return now }})

	fake := &fakePRPoller{
		openFn: func(repo string) (contract.PullRequestList, error) {
			return contract.PullRequestList{Meta: contract.PollMeta{Remaining: 5000, ServerDate: now}}, nil
		},
		updatedFn: func(repo string, since time.Time, etag string) (contract.PullRequestList, error) {
			return contract.PullRequestList{
				Items: []contract.PolledPR{
					{Repo: repo, Number: 30, State: "open", BaseSHA: "b0", HeadSHA: "h30", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(5 * time.Second)},
				},
				Meta: contract.PollMeta{Remaining: 5000, ETag: `"etag-new"`},
			}, nil
		},
	}

	poller := NewTriggerPoller(orch, fake, []string{"llm-d/router"}, tel)
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := poller.PollOnce(ctx); err == nil {
		t.Fatal("expected transient HandleEvent error")
	}
	if got := poller.states["llm-d/router"]; !got.prWatermark.Equal(now) || got.prETag != "" {
		t.Fatalf("expected watermark preserved and ETag cleared on transient error, got watermark=%v etag=%q", got.prWatermark, got.prETag)
	}

	st.mu.Lock()
	st.failEnqueue = false
	st.mu.Unlock()
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("retry PollOnce: %v", err)
	}
	if rec, err := base.ClaimNextRun(ctx, "w1", time.Minute); err != nil || rec == nil || rec.PRNumber != 30 {
		t.Fatalf("expected PR 30 retried on next tick, got %+v err=%v", rec, err)
	}
}
