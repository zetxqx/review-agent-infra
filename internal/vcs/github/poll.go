package github

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/zetxqx/review-agent-infra/pkg/contract"
)

const (
	maxPollBodyBytes      = 16 << 20
	maxPollErrorBodyBytes = 64 << 10
)

type pollHTTPStatusError struct {
	StatusCode int
	Method     string
	URLPath    string
	Body       string
}

func (e *pollHTTPStatusError) Error() string {
	return fmt.Sprintf("GitHub %s %s returned status %d: %s", e.Method, e.URLPath, e.StatusCode, e.Body)
}

func (e *pollHTTPStatusError) HTTPStatus() int {
	return e.StatusCode
}

func (p *Plugin) doPollGet(ctx context.Context, repo, urlPath, etag string) ([]byte, contract.PollMeta, error) {
	var extra http.Header
	if etag != "" {
		extra = http.Header{"If-None-Match": []string{etag}}
	}
	resp, err := p.doRawWithHeaders(ctx, repo, http.MethodGet, urlPath, "application/vnd.github+json", nil, extra)
	if err != nil {
		return nil, contract.PollMeta{Remaining: -1}, err
	}
	defer resp.Body.Close()

	meta := parsePollMeta(resp.Header)
	if resp.StatusCode == http.StatusNotModified {
		if meta.ETag == "" && etag != "" {
			meta.ETag = etag
		}
		meta.NotModified = true
		return nil, meta, nil
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errData, readErr := io.ReadAll(io.LimitReader(resp.Body, maxPollErrorBodyBytes))
		if readErr != nil {
			return nil, meta, readErr
		}
		return nil, meta, classifyPollHTTPError(http.MethodGet, urlPath, resp, errData, meta)
	}

	data, readErr := io.ReadAll(io.LimitReader(resp.Body, maxPollBodyBytes+1))
	if readErr != nil {
		return nil, meta, readErr
	}
	if int64(len(data)) > maxPollBodyBytes {
		return nil, meta, fmt.Errorf("GitHub response for %s exceeds %d byte cap", urlPath, maxPollBodyBytes)
	}
	return data, meta, nil
}

func parsePollMeta(h http.Header) contract.PollMeta {
	meta := contract.PollMeta{
		Remaining: -1,
		ETag:      strings.TrimSpace(h.Get("ETag")),
	}
	if rawRem := strings.TrimSpace(h.Get("X-RateLimit-Remaining")); rawRem != "" {
		if rem, err := strconv.Atoi(rawRem); err == nil && rem >= 0 {
			meta.Remaining = rem
		}
	}
	if rawReset := strings.TrimSpace(h.Get("X-RateLimit-Reset")); rawReset != "" {
		if sec, err := strconv.ParseInt(rawReset, 10, 64); err == nil && sec > 0 {
			meta.ResetAt = time.Unix(sec, 0).UTC()
		}
	}
	if rawDate := strings.TrimSpace(h.Get("Date")); rawDate != "" {
		if dt, err := http.ParseTime(rawDate); err == nil {
			meta.ServerDate = dt.UTC()
		}
	}
	return meta
}

func classifyPollHTTPError(method, urlPath string, resp *http.Response, body []byte, meta contract.PollMeta) error {
	msg := strings.TrimSpace(string(body))
	retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"), meta.ServerDate)
	primary := strings.TrimSpace(resp.Header.Get("X-RateLimit-Remaining")) == "0"

	if resp.StatusCode == http.StatusTooManyRequests {
		return &contract.RateLimitError{
			StatusCode: resp.StatusCode,
			Primary:    primary,
			RetryAfter: retryAfter,
			ResetAt:    meta.ResetAt,
			Message:    msg,
		}
	}
	if resp.StatusCode == http.StatusForbidden {
		if primary ||
			strings.TrimSpace(resp.Header.Get("Retry-After")) != "" ||
			isSecondaryRateLimitBody(msg) {
			return &contract.RateLimitError{
				StatusCode: resp.StatusCode,
				Primary:    primary,
				RetryAfter: retryAfter,
				ResetAt:    meta.ResetAt,
				Message:    msg,
			}
		}
	}
	return &pollHTTPStatusError{
		StatusCode: resp.StatusCode,
		Method:     method,
		URLPath:    urlPath,
		Body:       msg,
	}
}

func parseRetryAfter(raw string, serverDate time.Time) time.Duration {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0
	}
	const maxSeconds = math.MaxInt64 / int64(time.Second)
	if sec, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
		if sec <= 0 {
			return 0
		}
		if sec >= maxSeconds {
			return time.Duration(math.MaxInt64)
		}
		return time.Duration(sec) * time.Second
	} else if errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(trimmed, "-") {
		return time.Duration(math.MaxInt64)
	}
	if t, err := http.ParseTime(trimmed); err == nil {
		ref := serverDate
		if ref.IsZero() {
			ref = time.Now().UTC()
		}
		d := t.Sub(ref)
		if d > 0 {
			return d
		}
	}
	return 0
}

func isSecondaryRateLimitBody(msg string) bool {
	lower := strings.ToLower(msg)
	return strings.Contains(lower, "secondary rate limit") ||
		strings.Contains(lower, "rate limit exceeded") ||
		strings.Contains(lower, "abuse detection mechanism")
}
