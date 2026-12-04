package orchestrator

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	reviewv1 "github.com/zetxqx/review-agent-infra/gen/go/review/v1"
)

const (
	defaultLimiterSweepInterval = 5 * time.Minute
	defaultLimiterMaxBuckets    = 10000
)

type limiterBucket struct {
	hits      []time.Time
	expiresAt time.Time
	seq       uint64
}

type SlidingWindowLimiter struct {
	mu         sync.Mutex
	maxBuckets int
	lastSweep  time.Time
	seq        uint64
	// key: rate-limit bucket key (repo or author); value: accepted event timestamps and expiry metadata
	buckets map[string]*limiterBucket
}

func NewSlidingWindowLimiter() *SlidingWindowLimiter {
	return NewSlidingWindowLimiterWithCap(defaultLimiterMaxBuckets)
}

func NewSlidingWindowLimiterWithCap(maxBuckets int) *SlidingWindowLimiter {
	if maxBuckets <= 0 {
		maxBuckets = defaultLimiterMaxBuckets
	}
	return &SlidingWindowLimiter{
		maxBuckets: maxBuckets,
		// key: rate-limit bucket key (repo or author); value: accepted event timestamps and expiry metadata
		buckets: make(map[string]*limiterBucket),
	}
}

func (l *SlidingWindowLimiter) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buckets)
}

func (l *SlidingWindowLimiter) Prune(now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sweepExpiredLocked(now)
}

func (l *SlidingWindowLimiter) Allow(bucket string, now time.Time, window time.Duration, limit int) bool {
	if limit <= 0 || window <= 0 || bucket == "" {
		return true
	}
	cutoff := now.Add(-window)
	l.mu.Lock()
	defer l.mu.Unlock()

	sweepInterval := min(window, defaultLimiterSweepInterval)
	if l.lastSweep.IsZero() || now.Before(l.lastSweep) {
		l.lastSweep = now
	} else if now.Sub(l.lastSweep) >= sweepInterval {
		l.sweepExpiredLocked(now)
	}

	b := l.buckets[bucket]
	var kept []time.Time
	if b != nil {
		kept = b.hits[:0]
		for _, ts := range b.hits {
			if ts.After(cutoff) {
				kept = append(kept, ts)
			}
		}
		clear(b.hits[len(kept):])
	}
	if len(kept) >= limit {
		b.hits = kept
		b.expiresAt = latestTime(kept).Add(window)
		l.seq++
		b.seq = l.seq
		return false
	}
	kept = append(kept, now)
	if b == nil {
		if len(l.buckets) >= l.maxBuckets {
			l.sweepExpiredLocked(now)
			l.evictToCapLocked(l.maxBuckets - 1)
		}
		b = &limiterBucket{}
		l.buckets[bucket] = b
	}
	b.hits = kept
	b.expiresAt = latestTime(kept).Add(window)
	l.seq++
	b.seq = l.seq
	return true
}

func (l *SlidingWindowLimiter) sweepExpiredLocked(now time.Time) {
	l.lastSweep = now
	for k, b := range l.buckets {
		if !b.expiresAt.After(now) {
			delete(l.buckets, k)
		}
	}
}

func (l *SlidingWindowLimiter) evictToCapLocked(target int) {
	if target < 0 {
		target = 0
	}
	if len(l.buckets) <= target {
		return
	}
	type bucketAge struct {
		key       string
		expiresAt time.Time
		seq       uint64
	}
	items := make([]bucketAge, 0, len(l.buckets))
	for k, b := range l.buckets {
		items = append(items, bucketAge{key: k, expiresAt: b.expiresAt, seq: b.seq})
	}
	slices.SortFunc(items, func(a, b bucketAge) int {
		if c := a.expiresAt.Compare(b.expiresAt); c != 0 {
			return c
		}
		return cmp.Compare(a.seq, b.seq)
	})
	excess := len(items) - target
	for i := range excess {
		delete(l.buckets, items[i].key)
	}
}

func latestTime(times []time.Time) time.Time {
	var latest time.Time
	for _, t := range times {
		if t.After(latest) {
			latest = t
		}
	}
	return latest
}

type AdmissionResult struct {
	Allowed  bool
	Action   string
	Reason   string
	RunID    uuid.UUID
	Enqueued bool
}

func (o *Orchestrator) AdmissionCheck(ev *reviewv1.ReviewEvent, now time.Time) (bool, string) {
	if ev == nil {
		return false, "nil_event"
	}
	if ev.EventKind != reviewv1.EventKind_EVENT_KIND_REVIEW {
		return true, ""
	}
	if ev.IsDraft {
		return false, "draft_pr"
	}
	if ev.IsBotAuthor {
		return false, "bot_author"
	}

	targetHarness := PickProfile(o.cfg.Harness, ev.Repo, int(ev.PrNumber), ev.RequestedHarness)

	if ev.TriggerType == reviewv1.TriggerType_TRIGGER_TYPE_MANUAL_COMMAND {
		if !ev.IsMaintainer {
			o.telemetry.IncRateLimited(ev.Repo, targetHarness, "maintainer_required")
			return false, "maintainer_required"
		}
		if ev.RequestedHarness != nil && *ev.RequestedHarness != "" {
			if _, ok := o.cfg.Harness.Profiles[*ev.RequestedHarness]; !ok {
				o.telemetry.IncRateLimited(ev.Repo, *ev.RequestedHarness, "unknown_harness_profile")
				return false, "unknown_harness_profile"
			}
		}
	} else {
		if ev.IsFork && !ev.IsMaintainer && !o.isTrustedContributor(ev.Author) {
			o.telemetry.IncRateLimited(ev.Repo, targetHarness, "untrusted_fork_auto_skip")
			return false, "untrusted_fork_auto_skip"
		}
	}

	if !o.limiter.Allow("repo:"+ev.Repo, now, o.cfg.RateLimitWindow, o.cfg.MaxRunsPerRepoWindow) {
		o.telemetry.IncRateLimited(ev.Repo, targetHarness, "repo_rate_limit")
		return false, "repo_rate_limit"
	}
	actor := ev.TriggeredBy
	if actor == "" {
		actor = ev.Author
	}
	if actor != "" && !o.limiter.Allow("actor:"+strings.ToLower(actor), now, o.cfg.RateLimitWindow, o.cfg.MaxRunsPerAuthorWindow) {
		o.telemetry.IncRateLimited(ev.Repo, targetHarness, "author_rate_limit")
		return false, "author_rate_limit"
	}
	return true, ""
}

func (o *Orchestrator) HandleEvent(ctx context.Context, ev *reviewv1.ReviewEvent) (AdmissionResult, error) {
	if ev == nil || ev.EventKind == reviewv1.EventKind_EVENT_KIND_IGNORE || ev.EventKind == reviewv1.EventKind_EVENT_KIND_UNSPECIFIED {
		return AdmissionResult{Allowed: true, Action: "ignored"}, nil
	}
	if ev.EventKind == reviewv1.EventKind_EVENT_KIND_CLOSE {
		if err := o.store.SupersedeAll(ctx, ev.Repo, int(ev.PrNumber), ev.EventId); err != nil {
			return AdmissionResult{}, err
		}
		o.cancelInFlightForPR(ev.Repo, int(ev.PrNumber), uuid.Nil)
		return AdmissionResult{Allowed: true, Action: "superseded_closed"}, nil
	}
	if ev.EventKind == reviewv1.EventKind_EVENT_KIND_FEEDBACK {
		return AdmissionResult{Allowed: true, Action: "feedback_noted"}, nil
	}

	ok, reason := o.AdmissionCheck(ev, o.cfg.Now())
	if !ok {
		return AdmissionResult{Allowed: false, Action: "rejected", Reason: reason}, nil
	}

	debounce := o.cfg.DebounceWindow
	if ev.TriggerType == reviewv1.TriggerType_TRIGGER_TYPE_MANUAL_COMMAND {
		debounce = 0
	}
	runID, inserted, err := o.store.EnqueueOrSupersede(ctx, ev, debounce)
	if err != nil {
		return AdmissionResult{}, err
	}
	if inserted {
		o.cancelInFlightForPR(ev.Repo, int(ev.PrNumber), runID)
		o.signalWake()
	}
	return AdmissionResult{
		Allowed:  true,
		Action:   "enqueued",
		RunID:    runID,
		Enqueued: inserted,
	}, nil
}

func (o *Orchestrator) isTrustedContributor(login string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(login))
	if trimmed == "" {
		return false
	}
	return slices.ContainsFunc(o.cfg.TrustedContributors, func(cand string) bool {
		return strings.EqualFold(strings.TrimSpace(cand), trimmed)
	})
}
