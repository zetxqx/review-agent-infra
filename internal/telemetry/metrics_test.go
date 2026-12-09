package telemetry

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRegistryPrometheusExposition(t *testing.T) {
	reg := NewRegistry()
	reg.IncRun("llm-d/router", "openhands", "done")
	reg.IncRun("llm-d/router", "openhands", "done")
	reg.AddTokens("llm-d/router", "openhands", 1500, 320, 900)
	reg.ObserveRunDuration("llm-d/router", "openhands", 12.5)
	reg.IncRateLimited("llm-d/router", "openhands", "repo_window")

	srv := httptest.NewServer(reg.Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatalf("GET metrics: %v", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read metrics: %v", err)
	}
	text := string(raw)

	for _, want := range []string{
		`review_runs_total{repo="llm-d/router",harness="openhands",status="done"} 2`,
		`review_tokens_total{repo="llm-d/router",harness="openhands",kind="prompt"} 1500`,
		`review_tokens_total{repo="llm-d/router",harness="openhands",kind="completion"} 320`,
		`review_cached_tokens_total{repo="llm-d/router",harness="openhands"} 900`,
		`review_run_duration_seconds_bucket{repo="llm-d/router",harness="openhands",le="30"} 1`,
		`review_run_duration_seconds_count{repo="llm-d/router",harness="openhands"} 1`,
		`review_rate_limited_total{repo="llm-d/router",harness="openhands",reason="repo_window"} 1`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("metrics output missing %q:\n%s", want, text)
		}
	}
}

func TestRegistryPollMetricsAndGauges(t *testing.T) {
	var nilReg *Registry
	nilReg.IncPollRequest("a/b", "pulls", "200")
	nilReg.IncPollEvent("a/b", "auto")
	nilReg.IncPollTruncated("a/b")
	nilReg.SetPollLastSuccess("a/b", time.Unix(1796810000, 0))
	nilReg.SetGitHubRateLimitRemaining(4500)

	reg := NewRegistry()
	reg.IncPollRequest("llm-d/router", "pulls", "304")
	reg.IncPollRequest("llm-d/router", "comments", "200")
	reg.IncPollEvent("llm-d/router", "auto")
	reg.IncPollTruncated("llm-d/router")
	reg.SetPollLastSuccess("llm-d/router", time.Unix(1796810000, 0))
	reg.SetPollLastSuccess("llm-d/router", time.Unix(1796810030, 0))
	reg.SetGitHubRateLimitRemaining(4999)
	reg.SetGitHubRateLimitRemaining(4800)
	reg.SetGitHubRateLimitRemaining(-1)

	text := reg.Render()
	for _, want := range []string{
		`# TYPE review_poll_requests_total counter`,
		`review_poll_requests_total{repo="llm-d/router",endpoint="comments",status="200"} 1`,
		`review_poll_requests_total{repo="llm-d/router",endpoint="pulls",status="304"} 1`,
		`# TYPE review_poll_events_total counter`,
		`review_poll_events_total{repo="llm-d/router",kind="auto"} 1`,
		`# TYPE review_poll_truncated_total counter`,
		`review_poll_truncated_total{repo="llm-d/router"} 1`,
		`# TYPE review_poll_last_success_timestamp_seconds gauge`,
		`review_poll_last_success_timestamp_seconds{repo="llm-d/router"} 1796810030`,
		`# TYPE review_github_ratelimit_remaining gauge`,
		`review_github_ratelimit_remaining 4800`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("metrics output missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "1796810000") || strings.Contains(text, "4999") {
		t.Fatalf("expected gauges to overwrite previous values:\n%s", text)
	}
}
