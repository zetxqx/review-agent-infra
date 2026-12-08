package orchestrator

import (
	"context"
	"fmt"
	"testing"
	"time"

	reviewv1 "github.com/zetxqx/review-agent-infra/gen/go/review/v1"
	"github.com/zetxqx/review-agent-infra/internal/store"
	"github.com/zetxqx/review-agent-infra/internal/telemetry"
	"github.com/zetxqx/review-agent-infra/pkg/contract"
)

func TestNormalizeConfigAuthorRateLimit(t *testing.T) {
	cases := []struct {
		name       string
		in         Config
		wantAuthor int
		wantRepo   int
		wantWindow time.Duration
	}{
		{"default", Config{}, 10, 30, 10 * time.Minute},
		{"positive author", Config{MaxRunsPerAuthorWindow: 25}, 25, 30, 10 * time.Minute},
		{"negative author and repo", Config{RateLimitWindow: -time.Second, MaxRunsPerRepoWindow: -1, MaxRunsPerAuthorWindow: -1}, -1, 30, 10 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := normalizeConfig(tc.in)
			if got.MaxRunsPerAuthorWindow != tc.wantAuthor || got.MaxRunsPerRepoWindow != tc.wantRepo || got.RateLimitWindow != tc.wantWindow {
				t.Fatalf("got (author=%d, repo=%d, window=%v), want (author=%d, repo=%d, window=%v)",
					got.MaxRunsPerAuthorWindow, got.MaxRunsPerRepoWindow, got.RateLimitWindow,
					tc.wantAuthor, tc.wantRepo, tc.wantWindow)
			}
		})
	}
}

func TestAuthorRateLimitModes(t *testing.T) {
	ev := func(id int, author string) *reviewv1.ReviewEvent {
		return &reviewv1.ReviewEvent{
			EventId:      fmt.Sprintf("ev-%d", id),
			EventKind:    reviewv1.EventKind_EVENT_KIND_REVIEW,
			Repo:         "zetxqx/llm-d-router-review-mirror",
			PrNumber:     int32(id),
			BaseSha:      "base-1",
			HeadSha:      fmt.Sprintf("head-%d", id),
			Author:       author,
			TriggeredBy:  author,
			IsMaintainer: true,
			TriggerType:  reviewv1.TriggerType_TRIGGER_TYPE_AUTO,
		}
	}
	newOrch := func(cfg Config) *Orchestrator {
		return New(cfg, store.NewInMemoryStore(), &fakeVCS{}, fakeSandboxFunc(func(context.Context, contract.SandboxSpec) error { return nil }), newFakeBroker(), telemetry.NewRegistry())
	}

	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

	t.Run("default rejects 11th event from one author", func(t *testing.T) {
		orch := newOrch(Config{Now: func() time.Time { return now }})
		for i := 1; i <= 10; i++ {
			if res, err := orch.HandleEvent(context.Background(), ev(i, "alice")); err != nil || !res.Allowed {
				t.Fatalf("run %d: %+v err=%v", i, res, err)
			}
		}
		if res, err := orch.HandleEvent(context.Background(), ev(11, "alice")); err != nil || res.Allowed || res.Reason != "author_rate_limit" {
			t.Fatalf("expected author_rate_limit, got %+v err=%v", res, err)
		}
		if ok, reason := orch.AdmissionCheck(ev(12, "alice"), now); ok || reason != "author_rate_limit" {
			t.Fatalf("expected AdmissionCheck author_rate_limit, got ok=%v reason=%q", ok, reason)
		}
	})

	t.Run("positive limit rejects 3rd event from one author", func(t *testing.T) {
		orch := newOrch(Config{MaxRunsPerAuthorWindow: 2, Now: func() time.Time { return now }})
		for i := 1; i <= 2; i++ {
			if ok, reason := orch.AdmissionCheck(ev(i, "alice"), now); !ok {
				t.Fatalf("run %d rejected: %s", i, reason)
			}
		}
		if ok, reason := orch.AdmissionCheck(ev(3, "alice"), now); ok || reason != "author_rate_limit" {
			t.Fatalf("expected author_rate_limit, got ok=%v reason=%q", ok, reason)
		}
		if res, err := orch.HandleEvent(context.Background(), ev(4, "alice")); err != nil || res.Allowed || res.Reason != "author_rate_limit" {
			t.Fatalf("expected HandleEvent author_rate_limit, got %+v err=%v", res, err)
		}
	})

	t.Run("negative disables author limit while keeping repo limit", func(t *testing.T) {
		orch := newOrch(Config{MaxRunsPerAuthorWindow: -1, Now: func() time.Time { return now }})
		for i := 1; i <= 30; i++ {
			if res, err := orch.HandleEvent(context.Background(), ev(i, "zetxqx")); err != nil || !res.Allowed {
				t.Fatalf("run %d rejected: %+v err=%v", i, res, err)
			}
		}
		if res, err := orch.HandleEvent(context.Background(), ev(31, "zetxqx")); err != nil || res.Allowed || res.Reason != "repo_rate_limit" {
			t.Fatalf("expected repo_rate_limit, got %+v err=%v", res, err)
		}
		if ok, reason := orch.AdmissionCheck(ev(32, "zetxqx"), now); ok || reason != "repo_rate_limit" {
			t.Fatalf("expected AdmissionCheck repo_rate_limit, got ok=%v reason=%q", ok, reason)
		}
	})
}
