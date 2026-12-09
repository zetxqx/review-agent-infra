package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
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

func TestListOpenPullRequestsPaginationAndTruncation(t *testing.T) {
	ctx := context.Background()
	makePRs := func(startNum, count int) []ghPullRequest {
		out := make([]ghPullRequest, count)
		for i := range count {
			out[i] = ghPullRequest{
				Number: startNum + i,
				State:  "open",
				Title:  fmt.Sprintf("PR %d", startNum+i),
				User:   ghUser{Login: "alice", Type: "User"},
				Base:   ghRef{SHA: "base0"},
				Head:   ghRef{SHA: fmt.Sprintf("head%d", startNum+i), Repo: &ghRepo{FullName: "llm-d/router", Fork: false}},
			}
		}
		return out
	}

	t.Run("stops cleanly below page cap", func(t *testing.T) {
		var pages []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			if q.Get("state") != "open" || q.Get("sort") != "updated" || q.Get("direction") != "desc" || q.Get("per_page") != "100" {
				t.Fatalf("unexpected query params: %v", q)
			}
			pages = append(pages, q.Get("page"))
			w.Header().Set("Date", "Wed, 09 Dec 2026 10:00:00 GMT")
			w.Header().Set("X-RateLimit-Remaining", "4900")
			if q.Get("page") == "1" {
				_ = json.NewEncoder(w).Encode(makePRs(1, listPageSize))
				return
			}
			_ = json.NewEncoder(w).Encode(makePRs(101, 5))
		}))
		defer srv.Close()

		plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
		got, err := plugin.ListOpenPullRequests(ctx, "llm-d/router")
		if err != nil {
			t.Fatalf("ListOpenPullRequests: %v", err)
		}
		if len(got.Items) != 105 || got.Meta.Truncated || len(pages) != 2 || got.Meta.Remaining != 4900 {
			t.Fatalf("unexpected result: len=%d truncated=%v pages=%v meta=%+v", len(got.Items), got.Meta.Truncated, pages, got.Meta)
		}
	})

	t.Run("truncates at 1000 PR page cap", func(t *testing.T) {
		var pageCount int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			pageCount++
			p, _ := strconv.Atoi(r.URL.Query().Get("page"))
			_ = json.NewEncoder(w).Encode(makePRs((p-1)*listPageSize+1, listPageSize))
		}))
		defer srv.Close()

		plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
		got, err := plugin.ListOpenPullRequests(ctx, "llm-d/router")
		if err != nil {
			t.Fatalf("ListOpenPullRequests truncated: %v", err)
		}
		if len(got.Items) != maxListPages*listPageSize || !got.Meta.Truncated || pageCount != maxListPages {
			t.Fatalf("expected 1000 PRs and Truncated=true across %d pages, got len=%d truncated=%v pages=%d", maxListPages, len(got.Items), got.Meta.Truncated, pageCount)
		}
	})
}

func TestGetPullRequestAndWebhookNormalizationParity(t *testing.T) {
	ctx := context.Background()
	secret := []byte("parity-secret")

	fixtures := []struct {
		name      string
		prJSON    string
		wantFork  bool
		wantMaint bool
		wantBot   bool
		wantDraft bool
	}{
		{
			name:      "same-repo maintainer PR",
			prJSON:    `{"number":10,"state":"open","draft":false,"title":"T1","body":"B1","author_association":"MEMBER","user":{"login":"alice","type":"User"},"base":{"sha":"b1","repo":{"full_name":"llm-d/router","fork":false}},"head":{"sha":"h1","repo":{"full_name":"LLM-D/ROUTER","fork":false}},"created_at":"2026-12-09T09:00:00Z","updated_at":"2026-12-09T09:30:00Z"}`,
			wantFork:  false,
			wantMaint: true,
			wantBot:   false,
			wantDraft: false,
		},
		{
			name:      "fork contributor draft PR",
			prJSON:    `{"number":11,"state":"open","draft":true,"title":"T2","body":"B2","author_association":"FIRST_TIME_CONTRIBUTOR","user":{"login":"ext","type":"User"},"base":{"sha":"b2"},"head":{"sha":"h2","repo":{"full_name":"ext/router","fork":true}},"created_at":"2026-12-09T09:00:00Z","updated_at":"2026-12-09T09:30:00Z"}`,
			wantFork:  true,
			wantMaint: false,
			wantBot:   false,
			wantDraft: true,
		},
		{
			name:      "nil head repo fails closed as fork and detects bot",
			prJSON:    `{"number":12,"state":"open","draft":false,"title":"T3","body":"B3","author_association":"NONE","user":{"login":"dependabot[bot]","type":"Bot"},"base":{"sha":"b3"},"head":{"sha":"h3","repo":null},"created_at":"2026-12-09T09:00:00Z","updated_at":"2026-12-09T09:30:00Z"}`,
			wantFork:  true,
			wantMaint: false,
			wantBot:   true,
			wantDraft: false,
		},
	}

	for _, fx := range fixtures {
		t.Run(fx.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasPrefix(r.URL.Path, "/repos/llm-d/router/pulls/") {
					_, _ = io.WriteString(w, fx.prJSON)
					return
				}
				http.NotFound(w, r)
			}))
			defer srv.Close()

			plugin := NewPlugin(Config{WebhookSecret: secret, StaticToken: "ghs_test", APIBaseURL: srv.URL})
			whBody := []byte(fmt.Sprintf(`{"action":"opened","pull_request":%s,"repository":{"full_name":"llm-d/router"},"sender":{"login":"alice","type":"User"}}`, fx.prJSON))
			whHdr := make(http.Header)
			whHdr.Set("X-GitHub-Event", "pull_request")
			whHdr.Set("X-GitHub-Delivery", "d-parity")
			whHdr.Set("X-Hub-Signature-256", SignWebhookPayload(secret, whBody))
			ev, err := plugin.VerifyAndParseWebhook(ctx, whHdr, whBody)
			if err != nil {
				t.Fatalf("VerifyAndParseWebhook: %v", err)
			}
			if ev.PrNumber == 0 {
				t.Fatalf("expected non-zero PrNumber from webhook, got %+v", ev)
			}

			polled, err := plugin.GetPullRequest(ctx, "llm-d/router", int(ev.PrNumber))
			if err != nil {
				t.Fatalf("GetPullRequest: %v", err)
			}
			if polled.IsFork != ev.IsFork || polled.IsMaintainer != ev.IsMaintainer ||
				polled.IsBotAuthor != ev.IsBotAuthor || polled.Draft != ev.IsDraft ||
				polled.BaseSHA != ev.BaseSha || polled.HeadSHA != ev.HeadSha ||
				polled.Author != ev.Author || polled.Title != ev.PrTitle || polled.Body != ev.PrBody {
				t.Fatalf("polled %+v disagrees with webhook %+v", polled, ev)
			}
			if polled.IsFork != fx.wantFork || polled.IsMaintainer != fx.wantMaint ||
				polled.IsBotAuthor != fx.wantBot || polled.Draft != fx.wantDraft {
				t.Fatalf("unexpected fixture flags on %+v", polled)
			}
		})
	}
}

func TestListPullRequestsUpdatedSinceETagPaginationAndTruncation(t *testing.T) {
	ctx := context.Background()
	since := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

	makePR := func(num int, state string, updated time.Time) ghPullRequest {
		return ghPullRequest{
			Number:    num,
			State:     state,
			User:      ghUser{Login: "alice", Type: "User"},
			Base:      ghRef{SHA: "b0"},
			Head:      ghRef{SHA: fmt.Sprintf("h%d", num), Repo: &ghRepo{FullName: "llm-d/router"}},
			UpdatedAt: updated,
		}
	}

	t.Run("304 Not Modified returns no items and preserves ETag", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			if q.Get("state") != "all" || q.Get("sort") != "updated" || q.Get("direction") != "desc" || q.Get("per_page") != "100" {
				t.Fatalf("unexpected query params: %v", q)
			}
			if r.Header.Get("If-None-Match") != `"pr-etag-1"` {
				t.Fatalf("expected If-None-Match header, got %q", r.Header.Get("If-None-Match"))
			}
			w.Header().Set("ETag", `"pr-etag-1"`)
			w.Header().Set("X-RateLimit-Remaining", "4800")
			w.WriteHeader(http.StatusNotModified)
		}))
		defer srv.Close()

		plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
		got, err := plugin.ListPullRequestsUpdatedSince(ctx, "llm-d/router", since, `"pr-etag-1"`)
		if err != nil {
			t.Fatalf("ListPullRequestsUpdatedSince 304: %v", err)
		}
		if !got.Meta.NotModified || len(got.Items) != 0 || got.Meta.ETag != `"pr-etag-1"` || got.Meta.Remaining != 4800 {
			t.Fatalf("unexpected 304 result: %+v", got)
		}
	})

	t.Run("stops at first page ending before since without fetching page 3", func(t *testing.T) {
		var pages []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			page := r.URL.Query().Get("page")
			pages = append(pages, page)
			if page == "1" {
				if r.Header.Get("If-None-Match") != `"stale"` {
					t.Fatalf("expected If-None-Match on page 1, got %q", r.Header.Get("If-None-Match"))
				}
				w.Header().Set("ETag", `"pr-etag-2"`)
				batch := make([]ghPullRequest, listPageSize)
				for i := range listPageSize {
					batch[i] = makePR(1000-i, "open", since)
				}
				_ = json.NewEncoder(w).Encode(batch)
				return
			}
			if r.Header.Get("If-None-Match") != "" {
				t.Fatalf("page %s must not send If-None-Match, got %q", page, r.Header.Get("If-None-Match"))
			}
			if page == "2" {
				batch := make([]ghPullRequest, listPageSize)
				for i := range listPageSize {
					ts := since
					if i == listPageSize-1 {
						ts = since.Add(-time.Second)
					}
					batch[i] = makePR(900-i, "closed", ts)
				}
				_ = json.NewEncoder(w).Encode(batch)
				return
			}
			t.Fatalf("unexpected fetch of page %s after page 2 ended before since", page)
		}))
		defer srv.Close()

		plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
		got, err := plugin.ListPullRequestsUpdatedSince(ctx, "llm-d/router", since, `"stale"`)
		if err != nil {
			t.Fatalf("ListPullRequestsUpdatedSince: %v", err)
		}
		if len(got.Items) != 200 || got.Meta.Truncated || got.Meta.ETag != `"pr-etag-2"` || len(pages) != 2 {
			t.Fatalf("unexpected pagination result: len=%d truncated=%v pages=%v meta=%+v", len(got.Items), got.Meta.Truncated, pages, got.Meta)
		}
		if got.Items[199].State != "closed" {
			t.Fatalf("expected closed PR state preserved, got %q", got.Items[199].State)
		}
	})

	t.Run("sets Truncated when page 10 still ends at or after since", func(t *testing.T) {
		var pages int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			pages++
			batch := make([]ghPullRequest, listPageSize)
			for i := range listPageSize {
				batch[i] = makePR(pages*100+i, "open", since.Add(time.Minute))
			}
			_ = json.NewEncoder(w).Encode(batch)
		}))
		defer srv.Close()

		plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
		got, err := plugin.ListPullRequestsUpdatedSince(ctx, "llm-d/router", since, "")
		if err != nil {
			t.Fatalf("ListPullRequestsUpdatedSince truncated: %v", err)
		}
		if !got.Meta.Truncated || pages != maxListPages || len(got.Items) != maxListPages*listPageSize {
			t.Fatalf("expected Truncated=true at %d pages, got truncated=%v pages=%d items=%d", maxListPages, got.Meta.Truncated, pages, len(got.Items))
		}
	})
}

func TestListIssueCommentsSincePRDetectionDateAndParity(t *testing.T) {
	ctx := context.Background()
	since := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

	t.Run("304 Not Modified returns no items and Date header", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			if q.Get("sort") != "updated" || q.Get("direction") != "asc" || q.Get("per_page") != "100" || q.Get("since") != "2026-12-09T10:00:00Z" {
				t.Fatalf("unexpected query params: %v", q)
			}
			if r.Header.Get("If-None-Match") != `"cmt-etag-1"` {
				t.Fatalf("expected If-None-Match header, got %q", r.Header.Get("If-None-Match"))
			}
			w.Header().Set("Date", "Wed, 09 Dec 2026 10:05:00 GMT")
			w.Header().Set("ETag", `"cmt-etag-1"`)
			w.WriteHeader(http.StatusNotModified)
		}))
		defer srv.Close()

		plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
		got, err := plugin.ListIssueCommentsSince(ctx, "llm-d/router", since, `"cmt-etag-1"`)
		if err != nil {
			t.Fatalf("ListIssueCommentsSince 304: %v", err)
		}
		wantDate := time.Date(2026, 12, 9, 10, 5, 0, 0, time.UTC)
		if !got.Meta.NotModified || len(got.Items) != 0 || !got.Meta.ServerDate.Equal(wantDate) {
			t.Fatalf("unexpected 304 comment response: %+v", got)
		}
	})

	t.Run("normalizes html_url PRNumber, bots, maintainers, and review commands", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Date", "Wed, 09 Dec 2026 10:02:00 GMT")
			w.Header().Set("ETag", `"cmt-etag-2"`)
			_ = json.NewEncoder(w).Encode([]ghIssueCommentListItem{
				{
					ID:                1,
					HTMLURL:           "https://github.com/llm-d/router/pull/42#issuecomment-1",
					Body:              "/review openhands",
					AuthorAssociation: "MEMBER",
					User:              ghUser{Login: "alice", Type: "User"},
					CreatedAt:         since.Add(time.Second),
					UpdatedAt:         since.Add(time.Second),
				},
				{
					ID:                2,
					HTMLURL:           "https://github.com/llm-d/router/issues/42#issuecomment-2",
					Body:              "/review",
					AuthorAssociation: "OWNER",
					User:              ghUser{Login: "alice", Type: "User"},
					CreatedAt:         since.Add(2 * time.Second),
					UpdatedAt:         since.Add(2 * time.Second),
				},
				{
					ID:                3,
					HTMLURL:           "https://github.com/llm-d/router/pull/43#issuecomment-3",
					Body:              "/review",
					AuthorAssociation: "CONTRIBUTOR",
					User:              ghUser{Login: "helper[bot]", Type: "Bot"},
					CreatedAt:         since.Add(3 * time.Second),
					UpdatedAt:         since.Add(3 * time.Second),
				},
				{
					ID:                4,
					HTMLURL:           "https://github.com/llm-d/router/pull/44#issuecomment-4",
					Body:              "```\n/review codex\n```",
					AuthorAssociation: "OWNER",
					User:              ghUser{Login: "alice", Type: "User"},
					CreatedAt:         since.Add(4 * time.Second),
					UpdatedAt:         since.Add(4 * time.Second),
				},
			})
		}))
		defer srv.Close()

		plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
		got, err := plugin.ListIssueCommentsSince(ctx, "llm-d/router", since, "")
		if err != nil {
			t.Fatalf("ListIssueCommentsSince: %v", err)
		}
		if len(got.Items) != 4 || got.Meta.ETag != `"cmt-etag-2"` || got.Meta.Truncated {
			t.Fatalf("unexpected comment list: %+v", got)
		}
		if got.Items[0].PRNumber != 42 || !got.Items[0].IsMaintainer || got.Items[0].IsBotAuthor || !got.Items[0].IsReviewCommand || got.Items[0].RequestedHarness != "openhands" {
			t.Fatalf("unexpected item 0: %+v", got.Items[0])
		}
		if got.Items[1].PRNumber != 0 || !got.Items[1].IsReviewCommand {
			t.Fatalf("plain issue comment must yield PRNumber=0, got %+v", got.Items[1])
		}
		if got.Items[2].PRNumber != 43 || got.Items[2].IsMaintainer || !got.Items[2].IsBotAuthor {
			t.Fatalf("unexpected bot/non-maintainer item 2: %+v", got.Items[2])
		}
		if got.Items[3].PRNumber != 44 || got.Items[3].IsReviewCommand {
			t.Fatalf("fenced /review must not match, got %+v", got.Items[3])
		}
	})

	t.Run("paginates up to cap and sets Truncated", func(t *testing.T) {
		var pages int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			pages++
			batch := make([]ghIssueCommentListItem, listPageSize)
			for i := range listPageSize {
				batch[i] = ghIssueCommentListItem{
					ID:        int64(pages*100 + i),
					HTMLURL:   "https://github.com/llm-d/router/pull/10#issuecomment-1",
					Body:      "ok",
					User:      ghUser{Login: "alice", Type: "User"},
					CreatedAt: since,
					UpdatedAt: since,
				}
			}
			_ = json.NewEncoder(w).Encode(batch)
		}))
		defer srv.Close()

		plugin := NewPlugin(Config{StaticToken: "ghs_test", APIBaseURL: srv.URL})
		got, err := plugin.ListIssueCommentsSince(ctx, "llm-d/router", since, "")
		if err != nil {
			t.Fatalf("ListIssueCommentsSince truncated: %v", err)
		}
		if !got.Meta.Truncated || pages != maxListPages || len(got.Items) != maxListPages*listPageSize {
			t.Fatalf("expected Truncated=true across %d pages, got truncated=%v pages=%d len=%d", maxListPages, got.Meta.Truncated, pages, len(got.Items))
		}
	})
}
