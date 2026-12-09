package orchestrator

import (
	"context"
	"errors"
	"math"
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

func TestTriggerPollerSameTickOrderingAndSnapshotBehavior(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	st := store.NewInMemoryStore()
	st.SetClock(func() time.Time { return now })
	orch, tel := newTestPollerOrchestrator(t, st, Config{DebounceWindow: 20 * time.Second, Now: func() time.Time { return now }})

	phase := 0
	fake := &fakePRPoller{
		openFn: func(repo string) (contract.PullRequestList, error) {
			return contract.PullRequestList{
				Items: []contract.PolledPR{
					{Repo: repo, Number: 10, State: "open", BaseSHA: "b0", HeadSHA: "h10_1", Author: "alice", IsMaintainer: true, UpdatedAt: now},
					{Repo: repo, Number: 20, State: "open", BaseSHA: "b0", HeadSHA: "h20_1", Author: "bob", IsMaintainer: true, UpdatedAt: now},
				},
				Meta: contract.PollMeta{Remaining: 5000, ServerDate: now},
			}, nil
		},
		updatedFn: func(repo string, since time.Time, etag string) (contract.PullRequestList, error) {
			switch phase {
			case 1:
				return contract.PullRequestList{
					Items: []contract.PolledPR{
						{Repo: repo, Number: 10, State: "open", BaseSHA: "b0", HeadSHA: "h10_2", Author: "alice", IsMaintainer: true, UpdatedAt: now.Add(time.Second)},
						{Repo: repo, Number: 20, State: "open", BaseSHA: "b0", HeadSHA: "h20_2", Author: "bob", IsMaintainer: true, UpdatedAt: now.Add(time.Second)},
					},
					Meta: contract.PollMeta{Remaining: 5000, ServerDate: now.Add(2 * time.Second)},
				}, nil
			case 2:
				return contract.PullRequestList{
					Items: []contract.PolledPR{
						{Repo: repo, Number: 30, State: "open", BaseSHA: "b0", HeadSHA: "h30_1", Author: "carol", IsMaintainer: true, UpdatedAt: now.Add(10 * time.Second)},
						{Repo: repo, Number: 40, State: "open", BaseSHA: "b0", HeadSHA: "h40_1", Author: "dave", IsMaintainer: true, UpdatedAt: now.Add(10 * time.Second)},
					},
					Meta: contract.PollMeta{Remaining: 5000, ServerDate: now.Add(10 * time.Second)},
				}, nil
			default:
				return contract.PullRequestList{Meta: contract.PollMeta{NotModified: true, Remaining: 5000}}, nil
			}
		},
		commentsFn: func(repo string, since time.Time, etag string) (contract.IssueCommentList, error) {
			switch phase {
			case 1:
				return contract.IssueCommentList{
					Items: []contract.PolledComment{
						{ID: 1001, PRNumber: 10, Author: "maintainer", IsMaintainer: true, IsReviewCommand: true, RequestedHarness: "codex", CreatedAt: now.Add(time.Second), UpdatedAt: now.Add(time.Second)},
						{ID: 1002, PRNumber: 20, Author: "stranger", IsMaintainer: false, IsReviewCommand: true, RequestedHarness: "codex", CreatedAt: now.Add(time.Second), UpdatedAt: now.Add(time.Second)},
					},
					Meta: contract.PollMeta{Remaining: 5000, ServerDate: now.Add(2 * time.Second)},
				}, nil
			case 2:
				return contract.IssueCommentList{
					Items: []contract.PolledComment{
						{ID: 1003, PRNumber: 30, Author: "maintainer", IsMaintainer: true, IsReviewCommand: true, CreatedAt: now.Add(4 * time.Second), UpdatedAt: now.Add(4 * time.Second)},
						{ID: 1004, PRNumber: 40, Author: "stranger", IsMaintainer: false, IsReviewCommand: true, CreatedAt: now.Add(4 * time.Second), UpdatedAt: now.Add(4 * time.Second)},
					},
					Meta: contract.PollMeta{Remaining: 5000, ServerDate: now.Add(10 * time.Second)},
				}, nil
			default:
				return contract.IssueCommentList{Meta: contract.PollMeta{NotModified: true, Remaining: 5000, ServerDate: now.Add(10 * time.Second)}}, nil
			}
		},
		getPRFn: func(repo string, prNumber int) (*contract.PolledPR, error) {
			sha := map[int]string{10: "h10_2", 20: "h20_2", 30: "h30_1", 40: "h40_1"}[prNumber]
			return &contract.PolledPR{
				Repo: repo, Number: prNumber, State: "open", BaseSHA: "b0", HeadSHA: sha, Author: "user", IsMaintainer: true,
			}, nil
		},
	}

	poller := NewTriggerPoller(orch, fake, []string{"llm-d/router"}, tel)
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}

	phase = 1
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	rec10, err := st.ClaimNextRun(ctx, "w1", time.Minute)
	if err != nil || rec10 == nil || rec10.PRNumber != 10 || rec10.TriggerType != "manual_command" || rec10.RequestedHarness == nil || *rec10.RequestedHarness != "codex" {
		t.Fatalf("expected manual /review codex on PR 10 ready immediately and superseding auto, got %+v err=%v", rec10, err)
	}
	now = now.Add(25 * time.Second)
	rec20, err := st.ClaimNextRun(ctx, "w1", time.Minute)
	if err != nil || rec20 == nil || rec20.PRNumber != 20 || rec20.TriggerType != "auto" {
		t.Fatalf("expected PR 20 auto review intact after rejected non-maintainer /review, got %+v err=%v", rec20, err)
	}
	_, _ = st.MarkDoneIfActive(ctx, rec10.ID, "w1")
	_, _ = st.MarkDoneIfActive(ctx, rec20.ID, "w1")

	phase = 0
	fake.updatedFn = func(string, time.Time, string) (contract.PullRequestList, error) {
		return contract.PullRequestList{Meta: contract.PollMeta{NotModified: true, Remaining: 5000}}, nil
	}
	phase = 2
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := poller.states["llm-d/router"].openPRs[30]; !ok {
		t.Fatal("expected allowed /review on PR 30 to update openPRs snapshot")
	}
	if _, ok := poller.states["llm-d/router"].openPRs[40]; ok {
		t.Fatal("expected rejected /review on PR 40 not to touch openPRs snapshot")
	}
	rec30, err := st.ClaimNextRun(ctx, "w1", time.Minute)
	if err != nil || rec30 == nil || rec30.PRNumber != 30 || rec30.TriggerType != "manual_command" {
		t.Fatalf("expected PR 30 manual run queued, got %+v err=%v", rec30, err)
	}

	fake.updatedFn = func(repo string, since time.Time, etag string) (contract.PullRequestList, error) {
		return contract.PullRequestList{
			Items: []contract.PolledPR{
				{Repo: repo, Number: 30, State: "open", BaseSHA: "b0", HeadSHA: "h30_1", Author: "carol", IsMaintainer: true, UpdatedAt: now.Add(time.Second)},
				{Repo: repo, Number: 40, State: "open", BaseSHA: "b0", HeadSHA: "h40_1", Author: "dave", IsMaintainer: true, UpdatedAt: now.Add(time.Second)},
			},
			Meta: contract.PollMeta{Remaining: 5000, ServerDate: now.Add(time.Second)},
		}, nil
	}
	fake.commentsFn = func(string, time.Time, string) (contract.IssueCommentList, error) {
		return contract.IssueCommentList{Meta: contract.PollMeta{NotModified: true, Remaining: 5000}}, nil
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	now = now.Add(25 * time.Second)
	rec40, err := st.ClaimNextRun(ctx, "w1", time.Minute)
	if err != nil || rec40 == nil || rec40.PRNumber != 40 || rec40.TriggerType != "auto" {
		t.Fatalf("expected pending auto review for PR 40 only, got %+v err=%v", rec40, err)
	}
	if recExtra, err := st.ClaimNextRun(ctx, "w1", time.Minute); err != nil || recExtra != nil {
		t.Fatalf("expected PR 30 not to emit auto event after allowed /review updated snapshot, got %+v err=%v", recExtra, err)
	}
}

func TestTriggerPollerCommentCursorEditDedupPruningAndTransientRetry(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	base := store.NewInMemoryStore()
	base.SetClock(func() time.Time { return now })
	st := &failingPollStore{InMemoryStore: base}
	orch, tel := newTestPollerOrchestrator(t, st, Config{DebounceWindow: 0, Now: func() time.Time { return now }})

	var comments []contract.PolledComment
	var serverDate time.Time
	failGetPR := true

	fake := &fakePRPoller{
		openFn: func(repo string) (contract.PullRequestList, error) {
			return contract.PullRequestList{Meta: contract.PollMeta{Remaining: 5000, ServerDate: now}}, nil
		},
		commentsFn: func(repo string, since time.Time, etag string) (contract.IssueCommentList, error) {
			return contract.IssueCommentList{
				Items: comments,
				Meta:  contract.PollMeta{Remaining: 5000, ServerDate: serverDate, ETag: `"c-etag"`},
			}, nil
		},
		getPRFn: func(repo string, prNumber int) (*contract.PolledPR, error) {
			if failGetPR {
				return nil, errors.New("503 service unavailable")
			}
			return &contract.PolledPR{Repo: repo, Number: prNumber, State: "open", BaseSHA: "b0", HeadSHA: "h50", Author: "alice", IsMaintainer: true}, nil
		},
	}

	poller := NewTriggerPoller(orch, fake, []string{"llm-d/router"}, tel)
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}

	serverDate = now.Add(5 * time.Second)
	comments = []contract.PolledComment{
		{ID: 1, PRNumber: 50, Author: "alice", IsMaintainer: true, IsReviewCommand: true, CreatedAt: now.Add(-time.Second), UpdatedAt: now.Add(time.Second)},
		{ID: 2, PRNumber: 50, Author: "alice", IsMaintainer: true, IsReviewCommand: true, CreatedAt: now.Add(2 * time.Second), UpdatedAt: now.Add(2 * time.Second)},
	}
	if err := poller.PollOnce(ctx); err == nil {
		t.Fatal("expected GetPullRequest transient failure")
	}
	if !poller.states["llm-d/router"].commentSince.Equal(now.Add(time.Second)) {
		t.Fatalf("expected commentSince advanced past skipped pre-startup comment to 10:00:01 but not past failing comment 2, got %v", poller.states["llm-d/router"].commentSince)
	}
	if _, ok := poller.states["llm-d/router"].seenComments[2]; ok {
		t.Fatal("failing comment 2 must not be recorded in seenComments")
	}

	failGetPR = false
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("retry after GetPullRequest recovery failed: %v", err)
	}
	rec, err := base.ClaimNextRun(ctx, "w1", time.Minute)
	if err != nil || rec == nil || rec.ForceRerunSeq != 2 {
		t.Fatalf("expected comment 2 processed on retry, got %+v err=%v", rec, err)
	}
	_, _ = base.MarkDoneIfActive(ctx, rec.ID, "w1")

	serverDate = now.Add(30 * time.Second)
	comments = []contract.PolledComment{
		{ID: 2, PRNumber: 50, Author: "alice", IsMaintainer: true, IsReviewCommand: true, CreatedAt: now.Add(2 * time.Second), UpdatedAt: now.Add(25 * time.Second)},
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if recDup, err := base.ClaimNextRun(ctx, "w1", time.Minute); err != nil || recDup != nil {
		t.Fatalf("edited comment 2 within 60s must be ignored via seenComments, got %+v err=%v", recDup, err)
	}
	if poller.states["llm-d/router"].commentETag != "" {
		t.Fatalf("expected commentETag cleared when commentSince advanced, got %q", poller.states["llm-d/router"].commentETag)
	}

	serverDate = now.Add(3 * time.Minute)
	comments = nil
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(poller.states["llm-d/router"].seenComments) != 0 {
		t.Fatalf("expected old seenComments pruned after serverDate-60s advanced, got %+v", poller.states["llm-d/router"].seenComments)
	}

	serverDate = now.Add(4 * time.Minute)
	comments = []contract.PolledComment{
		{ID: 2, PRNumber: 50, Author: "alice", IsMaintainer: true, IsReviewCommand: true, CreatedAt: now.Add(2 * time.Second), UpdatedAt: now.Add(4 * time.Minute)},
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if recOldEdit, err := base.ClaimNextRun(ctx, "w1", time.Minute); err != nil || recOldEdit != nil {
		t.Fatalf("edited comment 2 after pruning must still be ignored via commentCreatedCutoff, got %+v err=%v", recOldEdit, err)
	}
}

type testHTTPStatusErr struct {
	code int
	msg  string
}

func (e testHTTPStatusErr) Error() string   { return e.msg }
func (e testHTTPStatusErr) HTTPStatus() int { return e.code }

func TestTriggerPollerMissingPRComment404And410SkippedWithoutBlocking(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	st := store.NewInMemoryStore()
	st.SetClock(func() time.Time { return now })
	orch, tel := newTestPollerOrchestrator(t, st, Config{DebounceWindow: 0, Now: func() time.Time { return now }})

	var comments []contract.PolledComment
	fake := &fakePRPoller{
		openFn: func(repo string) (contract.PullRequestList, error) {
			return contract.PullRequestList{Meta: contract.PollMeta{Remaining: 5000, ServerDate: now}}, nil
		},
		commentsFn: func(repo string, since time.Time, etag string) (contract.IssueCommentList, error) {
			return contract.IssueCommentList{
				Items: comments,
				Meta:  contract.PollMeta{Remaining: 5000, ServerDate: now.Add(10 * time.Second)},
			}, nil
		},
		getPRFn: func(repo string, prNumber int) (*contract.PolledPR, error) {
			switch prNumber {
			case 404:
				return nil, testHTTPStatusErr{code: 404, msg: "not found"}
			case 410:
				return nil, testHTTPStatusErr{code: 410, msg: "gone"}
			case 403:
				return nil, testHTTPStatusErr{code: 403, msg: "forbidden"}
			case 999:
				return nil, nil
			default:
				return &contract.PolledPR{Repo: repo, Number: prNumber, State: "open", BaseSHA: "b0", HeadSHA: "h50", Author: "alice", IsMaintainer: true}, nil
			}
		},
	}

	poller := NewTriggerPoller(orch, fake, []string{"llm-d/router"}, tel)
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}

	comments = []contract.PolledComment{
		{ID: 101, PRNumber: 404, Author: "alice", IsMaintainer: true, IsReviewCommand: true, CreatedAt: now.Add(time.Second), UpdatedAt: now.Add(time.Second)},
		{ID: 102, PRNumber: 410, Author: "alice", IsMaintainer: true, IsReviewCommand: true, CreatedAt: now.Add(2 * time.Second), UpdatedAt: now.Add(2 * time.Second)},
		{ID: 103, PRNumber: 50, Author: "alice", IsMaintainer: true, IsReviewCommand: true, CreatedAt: now.Add(3 * time.Second), UpdatedAt: now.Add(3 * time.Second)},
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("404/410 on missing PRs must not fail tick or block later comments, got %v", err)
	}
	if !poller.states["llm-d/router"].backoffUntil.IsZero() {
		t.Fatalf("404/410 on GetPullRequest must not trigger repo-level backoff, got %v", poller.states["llm-d/router"].backoffUntil)
	}
	if _, seen404 := poller.states["llm-d/router"].seenComments[101]; !seen404 {
		t.Fatal("expected 404 comment recorded in seenComments")
	}
	if _, seen410 := poller.states["llm-d/router"].seenComments[102]; !seen410 {
		t.Fatal("expected 410 comment recorded in seenComments")
	}
	if !poller.states["llm-d/router"].commentSince.Equal(now.Add(3 * time.Second)) {
		t.Fatalf("expected commentSince advanced to 10:00:03, got %v", poller.states["llm-d/router"].commentSince)
	}
	rec, err := st.ClaimNextRun(ctx, "w1", time.Minute)
	if err != nil || rec == nil || rec.PRNumber != 50 {
		t.Fatalf("expected later PR 50 comment processed after 404/410 skips, got %+v err=%v", rec, err)
	}

	comments = []contract.PolledComment{
		{ID: 105, PRNumber: 999, Author: "alice", IsMaintainer: true, IsReviewCommand: true, CreatedAt: now.Add(4 * time.Second), UpdatedAt: now.Add(4 * time.Second)},
	}
	if err := poller.PollOnce(ctx); err == nil {
		t.Fatal("expected nil PolledPR without error to fail cleanly instead of panicking")
	}

	comments = []contract.PolledComment{
		{ID: 104, PRNumber: 403, Author: "alice", IsMaintainer: true, IsReviewCommand: true, CreatedAt: now.Add(5 * time.Second), UpdatedAt: now.Add(5 * time.Second)},
	}
	if err := poller.PollOnce(ctx); err == nil {
		t.Fatal("expected 403 on GetPullRequest to stop and return error")
	}
	if _, seen403 := poller.states["llm-d/router"].seenComments[104]; seen403 {
		t.Fatal("403 comment must not be marked seen")
	}
	if poller.states["llm-d/router"].backoffUntil.IsZero() {
		t.Fatal("expected permanent 403 on GetPullRequest to set repo backoffUntil")
	}
}

func TestTriggerPollerTruncatedBaselineLargeRepoRule(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	st := store.NewInMemoryStore()
	st.SetClock(func() time.Time { return now })
	orch, tel := newTestPollerOrchestrator(t, st, Config{DebounceWindow: 0, Now: func() time.Time { return now }})

	phase := 0
	fake := &fakePRPoller{
		openFn: func(repo string) (contract.PullRequestList, error) {
			return contract.PullRequestList{
				Items: []contract.PolledPR{
					{Repo: repo, Number: 1000, State: "open", BaseSHA: "b0", HeadSHA: "h1000", Author: "alice", IsMaintainer: true, CreatedAt: now.Add(-time.Hour), UpdatedAt: now},
				},
				Meta: contract.PollMeta{Remaining: 5000, ServerDate: now, Truncated: true},
			}, nil
		},
		updatedFn: func(repo string, since time.Time, etag string) (contract.PullRequestList, error) {
			switch phase {
			case 1:
				return contract.PullRequestList{
					Items: []contract.PolledPR{
						{Repo: repo, Number: 5, State: "open", BaseSHA: "b0", HeadSHA: "h5_old", Author: "bob", IsMaintainer: true, CreatedAt: now.Add(-2 * time.Hour), UpdatedAt: now.Add(time.Second)},
						{Repo: repo, Number: 1001, State: "open", BaseSHA: "b0", HeadSHA: "h1001", Author: "carol", IsMaintainer: true, CreatedAt: now.Add(time.Second), UpdatedAt: now.Add(2 * time.Second)},
					},
					Meta: contract.PollMeta{Remaining: 5000, ServerDate: now.Add(2 * time.Second)},
				}, nil
			case 2:
				return contract.PullRequestList{
					Items: []contract.PolledPR{
						{Repo: repo, Number: 5, State: "open", BaseSHA: "b0", HeadSHA: "h5_new", Author: "bob", IsMaintainer: true, CreatedAt: now.Add(-2 * time.Hour), UpdatedAt: now.Add(3 * time.Second)},
					},
					Meta: contract.PollMeta{Remaining: 5000, ServerDate: now.Add(3 * time.Second)},
				}, nil
			default:
				return contract.PullRequestList{Meta: contract.PollMeta{NotModified: true, Remaining: 5000}}, nil
			}
		},
	}

	poller := NewTriggerPoller(orch, fake, []string{"llm-d/router"}, tel)
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if poller.states["llm-d/router"].baselineComplete {
		t.Fatal("expected baselineComplete=false on truncated baseline")
	}
	if !strings.Contains(tel.Render(), `review_poll_truncated_total{repo="llm-d/router"} 1`) {
		t.Fatalf("expected truncated counter metric:\n%s", tel.Render())
	}

	phase = 1
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	rec1, err := st.ClaimNextRun(ctx, "w1", time.Minute)
	if err != nil || rec1 == nil || rec1.PRNumber != 1001 {
		t.Fatalf("expected only post-baseline PR 1001 reviewed, got %+v err=%v", rec1, err)
	}
	if recExtra, err := st.ClaimNextRun(ctx, "w1", time.Minute); err != nil || recExtra != nil {
		t.Fatalf("pre-baseline PR 5 must be seeded silently without event, got %+v err=%v", recExtra, err)
	}

	phase = 2
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatal(err)
	}
	rec2, err := st.ClaimNextRun(ctx, "w1", time.Minute)
	if err != nil || rec2 == nil || rec2.PRNumber != 5 || rec2.HeadSHA != "h5_new" {
		t.Fatalf("expected subsequent push on pre-baseline PR 5 reviewed normally, got %+v err=%v", rec2, err)
	}
}

func TestTriggerPollerPermanentPerRepoErrorIsolation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	st := store.NewInMemoryStore()
	st.SetClock(func() time.Time { return now })
	orch, tel := newTestPollerOrchestrator(t, st, Config{Now: func() time.Time { return now }})

	// key: repository slug; value: number of poll calls
	calls := make(map[string]int)
	fake := &fakePRPoller{
		openFn: func(repo string) (contract.PullRequestList, error) {
			calls[repo]++
			if repo == "llm-d/forbidden" {
				return contract.PullRequestList{Meta: contract.PollMeta{Remaining: 5000}}, testHTTPStatusErr{code: 403, msg: "forbidden"}
			}
			return contract.PullRequestList{Meta: contract.PollMeta{Remaining: 5000, ServerDate: now}}, nil
		},
		updatedFn: func(repo string, since time.Time, etag string) (contract.PullRequestList, error) {
			calls[repo]++
			return contract.PullRequestList{Meta: contract.PollMeta{NotModified: true, Remaining: 5000}}, nil
		},
		commentsFn: func(repo string, since time.Time, etag string) (contract.IssueCommentList, error) {
			return contract.IssueCommentList{Meta: contract.PollMeta{NotModified: true, Remaining: 5000, ServerDate: now}}, nil
		},
	}

	poller := NewTriggerPoller(orch, fake, []string{"llm-d/forbidden", "llm-d/healthy"}, tel)
	_ = poller.PollOnce(ctx)
	_ = poller.PollOnce(ctx)
	if calls["llm-d/forbidden"] != 1 || calls["llm-d/healthy"] != 2 {
		t.Fatalf("expected forbidden repo backed off and healthy repo still polling, got calls=%v", calls)
	}

	now = now.Add(6 * time.Minute)
	_ = poller.PollOnce(ctx)
	if calls["llm-d/forbidden"] != 2 || calls["llm-d/healthy"] != 3 {
		t.Fatalf("expected forbidden repo retried after 5m backoff, got calls=%v", calls)
	}
}

func TestTriggerPollerRunBackoffAndContextCancellation(t *testing.T) {
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	st := store.NewInMemoryStore()
	orch, tel := newTestPollerOrchestrator(t, st, Config{Now: func() time.Time { return now }})

	type tickSpec struct {
		meta contract.PollMeta
		err  error
	}
	script := []tickSpec{
		{meta: contract.PollMeta{Remaining: 4999, ServerDate: now}},
		{meta: contract.PollMeta{Remaining: 400, ServerDate: now}},
		{meta: contract.PollMeta{Remaining: 50, ResetAt: now.Add(12 * time.Minute), ServerDate: now}},
		{meta: contract.PollMeta{Remaining: -1}, err: &contract.RateLimitError{StatusCode: 403, Primary: false, ResetAt: now.Add(20 * time.Minute), Message: "secondary rate limit"}},
		{meta: contract.PollMeta{Remaining: -1}, err: &contract.RateLimitError{StatusCode: 429, Primary: false}},
		{meta: contract.PollMeta{Remaining: -1}, err: &contract.RateLimitError{StatusCode: 429, Primary: false}},
		{meta: contract.PollMeta{Remaining: -1}, err: &contract.RateLimitError{StatusCode: 429, Primary: false}},
		{meta: contract.PollMeta{Remaining: -1}, err: &contract.RateLimitError{StatusCode: 429, Primary: false}},
		{meta: contract.PollMeta{Remaining: -1}, err: &contract.RateLimitError{StatusCode: 403, Primary: true, ResetAt: now.Add(20 * time.Minute)}},
		{meta: contract.PollMeta{Remaining: -1}, err: &contract.RateLimitError{StatusCode: 403, Primary: true, ResetAt: now.Add(2 * time.Hour)}},
		{meta: contract.PollMeta{Remaining: -1}, err: &contract.RateLimitError{StatusCode: 429, Primary: true, RetryAfter: 45 * time.Second, ResetAt: now.Add(20 * time.Minute)}},
		{meta: contract.PollMeta{Remaining: -1}, err: &contract.RateLimitError{StatusCode: 429, Primary: false, RetryAfter: time.Duration(math.MaxInt64)}},
		{meta: contract.PollMeta{Remaining: 4500, ServerDate: now}},
	}

	step := 0
	fake := &fakePRPoller{
		openFn: func(repo string) (contract.PullRequestList, error) {
			s := script[step]
			step++
			return contract.PullRequestList{Meta: s.meta}, s.err
		},
		updatedFn: func(repo string, since time.Time, etag string) (contract.PullRequestList, error) {
			s := script[step]
			step++
			return contract.PullRequestList{Meta: s.meta}, s.err
		},
		commentsFn: func(repo string, since time.Time, etag string) (contract.IssueCommentList, error) {
			return contract.IssueCommentList{Meta: contract.PollMeta{NotModified: true, Remaining: -1, ServerDate: now}}, nil
		},
	}

	poller := NewTriggerPoller(orch, fake, []string{"llm-d/router"}, tel)
	ctx, cancel := context.WithCancel(context.Background())
	var sleeps []time.Duration
	poller.sleep = func(_ context.Context, d time.Duration) bool {
		sleeps = append(sleeps, d)
		if len(sleeps) >= len(script) {
			cancel()
			return false
		}
		return true
	}

	poller.Run(ctx, 30*time.Second)

	wantSleeps := []time.Duration{
		30 * time.Second,
		60 * time.Second,
		12 * time.Minute,
		30 * time.Second,
		60 * time.Second,
		120 * time.Second,
		240 * time.Second,
		5 * time.Minute,
		20 * time.Minute,
		time.Hour,
		45 * time.Second,
		time.Hour,
		30 * time.Second,
	}
	if len(sleeps) != len(wantSleeps) {
		t.Fatalf("got sleeps %v, want %v", sleeps, wantSleeps)
	}
	for i := range wantSleeps {
		if sleeps[i] != wantSleeps[i] {
			t.Fatalf("sleep[%d] = %v, want %v (all=%v)", i, sleeps[i], wantSleeps[i], sleeps)
		}
	}

	multiPoller := NewTriggerPoller(orch, &fakePRPoller{
		openFn: func(repo string) (contract.PullRequestList, error) {
			if repo == "llm-d/first" {
				return contract.PullRequestList{Meta: contract.PollMeta{Remaining: 50, ResetAt: now.Add(12 * time.Minute), ServerDate: now}}, nil
			}
			return contract.PullRequestList{Meta: contract.PollMeta{Remaining: 50, ServerDate: now}}, nil
		},
	}, []string{"llm-d/first", "llm-d/second"}, tel)
	multiCtx, multiCancel := context.WithCancel(context.Background())
	var multiSleep time.Duration
	multiPoller.sleep = func(_ context.Context, d time.Duration) bool {
		multiSleep = d
		multiCancel()
		return false
	}
	multiPoller.Run(multiCtx, 30*time.Second)
	if multiSleep != 12*time.Minute {
		t.Fatalf("expected ResetAt from first repo preserved when second repo omitted ResetAt, got sleep %v", multiSleep)
	}

	cancelCtx, cancelReal := context.WithCancel(context.Background())
	pollerRealSleep := NewTriggerPoller(orch, &fakePRPoller{}, []string{"llm-d/router"}, tel)
	done := make(chan struct{})
	go func() {
		pollerRealSleep.Run(cancelCtx, time.Hour)
		close(done)
	}()
	time.Sleep(15 * time.Millisecond)
	cancelReal()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not exit promptly on ctx.Done() during sleep")
	}
}
