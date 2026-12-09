package contract

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestRateLimitErrorFormattingAndAs(t *testing.T) {
	var nilErr *RateLimitError
	if got := nilErr.Error(); got == "" {
		t.Fatal("expected non-empty message for nil RateLimitError")
	}

	plain := &RateLimitError{StatusCode: 429}
	if got := plain.Error(); !strings.Contains(got, "429") {
		t.Fatalf("expected status code in %q", got)
	}

	detailed := &RateLimitError{
		StatusCode: 403,
		Primary:    true,
		RetryAfter: 30 * time.Second,
		ResetAt:    time.Unix(1700000000, 0).UTC(),
		Message:    "secondary rate limit",
	}
	if got := detailed.Error(); !strings.Contains(got, "403") || !strings.Contains(got, "secondary rate limit") {
		t.Fatalf("unexpected error string: %q", got)
	}

	wrapped := errors.Join(errors.New("poll failed"), detailed)
	var target *RateLimitError
	if !errors.As(wrapped, &target) || !target.Primary || target.RetryAfter != 30*time.Second || target.ResetAt.Unix() != 1700000000 {
		t.Fatalf("errors.As failed on wrapped RateLimitError: %+v", target)
	}
}
