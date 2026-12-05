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

func TestNormalizeConfigRateLimits(t *testing.T) {
	cases := []struct {
		name string
		in   Config
		want Config
	}{
		{"defaults", Config{}, Config{RateLimitWindow: 10 * time.Minute, MaxRunsPerRepoWindow: 30, MaxRunsPerAuthorWindow: 10}},
		{"positive", Config{RateLimitWindow: 45 * time.Second, MaxRunsPerRepoWindow: 100, MaxRunsPerAuthorWindow: 25}, Config{RateLimitWindow: 45 * time.Second, MaxRunsPerRepoWindow: 100, MaxRunsPerAuthorWindow: 25}},
		{"negative", Config{RateLimitWindow: -time.Second, MaxRunsPerRepoWindow: -1, MaxRunsPerAuthorWindow: -5}, Config{RateLimitWindow: -time.Second, MaxRunsPerRepoWindow: -1, MaxRunsPerAuthorWindow: -5}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := normalizeConfig(tc.in)
			if got.RateLimitWindow != tc.want.RateLimitWindow || got.MaxRunsPerRepoWindow != tc.want.MaxRunsPerRepoWindow || got.MaxRunsPerAuthorWindow != tc.want.MaxRunsPerAuthorWindow {
				t.Fatalf("got (%v, %d, %d), want (%v, %d, %d)", got.RateLimitWindow, got.MaxRunsPerRepoWindow, got.MaxRunsPerAuthorWindow, tc.want.RateLimitWindow, tc.want.MaxRunsPerRepoWindow, tc.want.MaxRunsPerAuthorWindow)
			}
		})
	}
}

func TestRateLimitModes(t *testing.T) {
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

	t.Run("defaults and custom window", func(t *testing.T) {
		now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
		orch := newOrch(Config{Now: func() time.Time { return now }})
		for i := 1; i <= 10; i++ {
			if res, err := orch.HandleEvent(context.Background(), ev(i, "alice")); err != nil || !res.Allowed {
				t.Fatalf("run %d: %+v err=%v", i, res, err)
			}
		}
		if res, err := orch.HandleEvent(context.Background(), ev(11, "alice")); err != nil || res.Allowed || res.Reason != "author_rate_limit" {
			t.Fatalf("expected author_rate_limit, got %+v err=%v", res, err)
		}
		now = now.Add(10*time.Minute + time.Second)
		if res, err := orch.HandleEvent(context.Background(), ev(12, "alice")); err != nil || !res.Allowed {
			t.Fatalf("expected allowed after default window, got %+v err=%v", res, err)
		}

		custom := newOrch(Config{RateLimitWindow: 30 * time.Second, MaxRunsPerRepoWindow: 3, MaxRunsPerAuthorWindow: 2, Now: func() time.Time { return now }})
		for i := 1; i <= 2; i++ {
			if ok, reason := custom.AdmissionCheck(ev(i, "alice"), now); !ok {
				t.Fatalf("custom run %d rejected: %s", i, reason)
			}
		}
		if ok, reason := custom.AdmissionCheck(ev(3, "alice"), now); ok || reason != "author_rate_limit" {
			t.Fatalf("expected author_rate_limit, got ok=%v reason=%q", ok, reason)
		}
		if ok, reason := custom.AdmissionCheck(ev(4, "bob"), now); ok || reason != "repo_rate_limit" {
			t.Fatalf("expected repo_rate_limit, got ok=%v reason=%q", ok, reason)
		}
		if ok, reason := custom.AdmissionCheck(ev(5, "bob"), now.Add(31*time.Second)); !ok {
			t.Fatalf("expected allowed after custom window, got %q", reason)
		}
	})

	t.Run("negative disables author only", func(t *testing.T) {
		now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
		orch := newOrch(Config{RateLimitWindow: time.Minute, MaxRunsPerRepoWindow: 12, MaxRunsPerAuthorWindow: -1, Now: func() time.Time { return now }})
		for i := 1; i <= 12; i++ {
			if res, err := orch.HandleEvent(context.Background(), ev(i, "zetxqx")); err != nil || !res.Allowed {
				t.Fatalf("run %d rejected: %+v err=%v", i, res, err)
			}
		}
		if res, err := orch.HandleEvent(context.Background(), ev(13, "zetxqx")); err != nil || res.Allowed || res.Reason != "repo_rate_limit" {
			t.Fatalf("expected repo_rate_limit, got %+v err=%v", res, err)
		}
	})

	t.Run("negative disables repo only", func(t *testing.T) {
		now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
		orch := newOrch(Config{RateLimitWindow: time.Minute, MaxRunsPerRepoWindow: -1, MaxRunsPerAuthorWindow: 2, Now: func() time.Time { return now }})
		for i := 1; i <= 35; i++ {
			if ok, reason := orch.AdmissionCheck(ev(i, fmt.Sprintf("u%d", i)), now); !ok {
				t.Fatalf("distinct author %d rejected: %q", i, reason)
			}
		}
		for i := 1; i <= 2; i++ {
			if res, err := orch.HandleEvent(context.Background(), ev(100+i, "alice")); err != nil || !res.Allowed {
				t.Fatalf("alice run %d rejected: %+v err=%v", i, res, err)
			}
		}
		if res, err := orch.HandleEvent(context.Background(), ev(103, "alice")); err != nil || res.Allowed || res.Reason != "author_rate_limit" {
			t.Fatalf("expected author_rate_limit, got %+v err=%v", res, err)
		}
	})

	t.Run("negative window disables all", func(t *testing.T) {
		now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
		orch := newOrch(Config{RateLimitWindow: -time.Second, MaxRunsPerRepoWindow: 1, MaxRunsPerAuthorWindow: 1, Now: func() time.Time { return now }})
		for i := 1; i <= 5; i++ {
			if ok, reason := orch.AdmissionCheck(ev(i, "zetxqx"), now); !ok {
				t.Fatalf("AdmissionCheck %d rejected: %q", i, reason)
			}
			if res, err := orch.HandleEvent(context.Background(), ev(100+i, "zetxqx")); err != nil || !res.Allowed {
				t.Fatalf("HandleEvent %d rejected: %+v err=%v", i, res, err)
			}
		}
	})
}
