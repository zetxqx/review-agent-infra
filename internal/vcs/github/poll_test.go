package github

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zetxqx/review-agent-infra/pkg/contract"
)

func TestDoPollGetHeadersAndNotModified(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Date", "Wed, 09 Dec 2026 10:00:00 GMT")
		w.Header().Set("X-RateLimit-Remaining", "4321")
		w.Header().Set("X-RateLimit-Reset", "1796814000")
		w.Header().Set("ETag", `"v1"`)
		if r.Header.Get("If-None-Match") == `"v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer srv.Close()

	plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
	body, meta, err := plugin.doPollGet(ctx, "llm-d/router", "/repos/llm-d/router/pulls", "")
	if err != nil {
		t.Fatalf("doPollGet 200: %v", err)
	}
	if string(body) != `{"ok":true}` {
		t.Fatalf("unexpected body %q", string(body))
	}
	if meta.NotModified || meta.ETag != `"v1"` || meta.Remaining != 4321 || meta.ResetAt.Unix() != 1796814000 {
		t.Fatalf("unexpected PollMeta on 200: %+v", meta)
	}
	wantDate := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	if !meta.ServerDate.Equal(wantDate) {
		t.Fatalf("ServerDate = %v, want %v", meta.ServerDate, wantDate)
	}

	body304, meta304, err := plugin.doPollGet(ctx, "llm-d/router", "/repos/llm-d/router/pulls", `"v1"`)
	if err != nil {
		t.Fatalf("doPollGet 304: %v", err)
	}
	if body304 != nil || !meta304.NotModified || meta304.ETag != `"v1"` || meta304.Remaining != 4321 {
		t.Fatalf("unexpected 304 result: body=%v meta=%+v", body304, meta304)
	}
}

func TestDoPollGetRateLimitVsPermanent403(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		status int
		// key: HTTP header name; value: header value
		headers        map[string]string
		body           string
		wantRateLimit  bool
		wantPrimary    bool
		wantRetryAfter time.Duration
	}{
		{
			name:   "429 with Retry-After seconds",
			status: http.StatusTooManyRequests,
			// key: HTTP header name; value: header value
			headers:        map[string]string{"Retry-After": "45", "X-RateLimit-Remaining": "10"},
			body:           `{"message":"slow down"}`,
			wantRateLimit:  true,
			wantPrimary:    false,
			wantRetryAfter: 45 * time.Second,
		},
		{
			name:   "429 with Retry-After HTTP date",
			status: http.StatusTooManyRequests,
			// key: HTTP header name; value: header value
			headers:        map[string]string{"Date": "Wed, 09 Dec 2026 10:00:00 GMT", "Retry-After": "Wed, 09 Dec 2026 10:01:30 GMT"},
			body:           `{"message":"retry later"}`,
			wantRateLimit:  true,
			wantPrimary:    false,
			wantRetryAfter: 90 * time.Second,
		},
		{
			name:   "403 primary rate limit X-RateLimit-Remaining=0",
			status: http.StatusForbidden,
			// key: HTTP header name; value: header value
			headers:       map[string]string{"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1796814000"},
			body:          `{"message":"API rate limit exceeded"}`,
			wantRateLimit: true,
			wantPrimary:   true,
		},
		{
			name:   "403 secondary rate limit via Retry-After",
			status: http.StatusForbidden,
			// key: HTTP header name; value: header value
			headers:        map[string]string{"Retry-After": "60", "X-RateLimit-Remaining": "4999"},
			body:           `{"message":"forbidden"}`,
			wantRateLimit:  true,
			wantPrimary:    false,
			wantRetryAfter: 60 * time.Second,
		},
		{
			name:   "403 secondary rate limit via body",
			status: http.StatusForbidden,
			// key: HTTP header name; value: header value
			headers:       map[string]string{"X-RateLimit-Remaining": "4999"},
			body:          `{"message":"You have exceeded a secondary rate limit."}`,
			wantRateLimit: true,
			wantPrimary:   false,
		},
		{
			name:   "permanent 403 permission denied",
			status: http.StatusForbidden,
			// key: HTTP header name; value: header value
			headers:       map[string]string{"X-RateLimit-Remaining": "4999"},
			body:          `{"message":"Resource not accessible by integration"}`,
			wantRateLimit: false,
		},
		{
			name:   "permanent 404 not found",
			status: http.StatusNotFound,
			// key: HTTP header name; value: header value
			headers:       map[string]string{"X-RateLimit-Remaining": "4999"},
			body:          `{"message":"Not Found"}`,
			wantRateLimit: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				for k, v := range tc.headers {
					w.Header().Set(k, v)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()

			plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
			_, _, err := plugin.doPollGet(ctx, "llm-d/router", "/repos/llm-d/router/pulls", "")
			if err == nil {
				t.Fatal("expected error")
			}

			var rlErr *contract.RateLimitError
			isRL := errors.As(err, &rlErr)
			if isRL != tc.wantRateLimit {
				t.Fatalf("RateLimitError=%v, want %v (err=%v)", isRL, tc.wantRateLimit, err)
			}
			if tc.wantRateLimit {
				if rlErr.StatusCode != tc.status || rlErr.Primary != tc.wantPrimary || rlErr.RetryAfter != tc.wantRetryAfter {
					t.Fatalf("unexpected RateLimitError %+v", rlErr)
				}
			} else {
				var statusErr interface{ HTTPStatus() int }
				if !errors.As(err, &statusErr) || statusErr.HTTPStatus() != tc.status {
					t.Fatalf("expected HTTPStatus %d, got %v", tc.status, err)
				}
			}
		})
	}
}

func TestDoPollGetOversizedErrorBodyAndHugeRetryAfter(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "99999999999999")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, strings.Repeat("x", maxPollBodyBytes+1024))
	}))
	defer srv.Close()

	plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
	_, _, err := plugin.doPollGet(ctx, "llm-d/router", "/repos/llm-d/router/pulls", "")
	var rlErr *contract.RateLimitError
	if !errors.As(err, &rlErr) {
		t.Fatalf("expected RateLimitError on >16MiB 429 body, got %v", err)
	}
	if len(rlErr.Message) != maxPollErrorBodyBytes {
		t.Fatalf("expected error message capped at %d bytes, got %d", maxPollErrorBodyBytes, len(rlErr.Message))
	}
	if rlErr.RetryAfter <= 0 {
		t.Fatalf("expected clamped positive RetryAfter without overflow, got %v", rlErr.RetryAfter)
	}
}

func TestDoPollGetMissingHeadersYieldNegativeRemaining(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, strings.Repeat(" ", 2))
	}))
	defer srv.Close()

	plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
	_, meta, err := plugin.doPollGet(context.Background(), "llm-d/router", "/test", "")
	if err != nil {
		t.Fatalf("doPollGet: %v", err)
	}
	if meta.Remaining != -1 {
		t.Fatalf("expected Remaining=-1 when header omitted, got %d", meta.Remaining)
	}
}
