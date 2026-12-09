package contract

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	reviewv1 "github.com/zetxqx/review-agent-infra/gen/go/review/v1"
)

// SandboxSpec defines the controller endpoint, opaque session token, and execution constraints for one disposable sandbox run.
type SandboxSpec struct {
	ShortRunID     string
	ShardIndex     int
	Attempt        int
	Role           string
	HarnessProfile string
	HarnessImage   string
	ControllerURL  string
	TaskToken      string
	TimeoutSeconds int
}

// UpstreamRequest holds the sanitized HTTP destination, authoritative headers, and body emitted by UpstreamProvider.
type UpstreamRequest struct {
	URL     string
	Headers http.Header
	Body    []byte
}

// InlineComment represents one anchored review comment placed on a diff line or file.
type InlineComment struct {
	Fingerprint string
	Category    string
	File        string
	Line        int32
	Side        string
	Body        string
}

// PublishRequest bundles the atomic review payload submitted through VCSPlugin.PublishReview.
type PublishRequest struct {
	Repo         string
	PRNumber     int
	CommitID     string
	RunID        string
	Event        string
	Summary      string
	Inlines      []InlineComment
	FileComments []InlineComment
	Fingerprints []string
}

// PublishedComment records one posted comment ID mapped back to its dedup fingerprint.
type PublishedComment struct {
	Fingerprint string
	Category    string
	CommentID   int64
}

// PublishResult summarizes the review ID and posted comments returned by VCSPlugin.PublishReview.
type PublishResult struct {
	ReviewID int64
	Comments []PublishedComment
}

// FeedbackSample records reaction counts and resolution status polled for a previously posted comment.
type FeedbackSample struct {
	CommentID            int64
	ThumbsUp             int
	ThumbsDown           int
	ResolvedInNextCommit bool
}

// RunRecord identifies a claimed review run passed to ContextProviders.
type RunRecord struct {
	ID             string
	Repo           string
	PRNumber       int
	BaseSHA        string
	HeadSHA        string
	TriggerType    string
	HarnessProfile string
}

// VCSPlugin integrates webhook ingestion, repository reads, idempotent review publishing, PR marker dedup, and feedback polling.
type VCSPlugin interface {
	VerifyAndParseWebhook(ctx context.Context, headers http.Header, body []byte) (*reviewv1.ReviewEvent, error)
	GetHeadSHA(ctx context.Context, repo string, prNumber int) (string, error)
	FetchDiffAndTarball(ctx context.Context, repo string, prNumber int, baseSHA, headSHA string) (diffPatch []byte, tarball io.ReadCloser, err error)
	// FetchBaseRules returns review rule payloads keyed by repository-relative file path; value is raw rule bytes.
	FetchBaseRules(ctx context.Context, repo, baseSHA string, changedFiles []string) (map[string][]byte, error)
	ListPublishedFingerprints(ctx context.Context, repo string, prNumber int) ([]string, error)
	PublishReview(ctx context.Context, req PublishRequest) (*PublishResult, error)
	PollFeedback(ctx context.Context, repo string, prNumber int, commentIDs []int64) ([]FeedbackSample, error)
}

// CheckLogFetcher is an optional VCS extension probed by type assertion to retrieve truncated CI failure logs.
type CheckLogFetcher interface {
	FetchCheckLogs(ctx context.Context, repo string, prNumber int, headSHA string, maxBytes int) ([]byte, error)
}

// PolledPR normalizes a pull-request snapshot returned by PullRequestPoller for polling trigger evaluation.
type PolledPR struct {
	Repo         string
	Number       int
	State        string
	Draft        bool
	Title        string
	Body         string
	BaseSHA      string
	HeadSHA      string
	Author       string
	IsBotAuthor  bool
	IsFork       bool
	IsMaintainer bool
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// PolledComment normalizes an issue or pull-request conversation comment returned by PullRequestPoller.
// PRNumber is positive only for pull-request comments; IsReviewCommand and RequestedHarness reflect slash-command parsing.
type PolledComment struct {
	ID               int64
	PRNumber         int
	Author           string
	IsBotAuthor      bool
	IsMaintainer     bool
	IsReviewCommand  bool
	RequestedHarness string
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// PollMeta captures rate-limit quota, upstream server clock, conditional-request ETag, and page-cap metadata.
// Remaining is negative when the upstream response omits a remaining-quota header.
type PollMeta struct {
	Remaining   int
	ResetAt     time.Time
	ServerDate  time.Time
	ETag        string
	NotModified bool
	Truncated   bool
}

// PullRequestList bundles normalized pull requests returned by a list endpoint with response PollMeta.
type PullRequestList struct {
	Items []PolledPR
	Meta  PollMeta
}

// IssueCommentList bundles normalized conversation comments returned by ListIssueCommentsSince with response PollMeta.
type IssueCommentList struct {
	Items []PolledComment
	Meta  PollMeta
}

// RateLimitError reports an upstream rate-limit response (HTTP 429 or rate-limit HTTP 403) and retry hints.
// Primary is true when X-RateLimit-Remaining reached 0 (primary quota exhaustion); secondary rate limits leave Primary false.
// Permanent permission errors must never be returned as RateLimitError.
type RateLimitError struct {
	StatusCode int
	Primary    bool
	RetryAfter time.Duration
	ResetAt    time.Time
	Message    string
}

// Error returns a concise description of the rate-limit error including its HTTP status code.
func (e *RateLimitError) Error() string {
	if e == nil {
		return "rate limit exceeded"
	}
	if e.Message != "" {
		return fmt.Sprintf("rate limit exceeded (status %d): %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("rate limit exceeded (status %d)", e.StatusCode)
}

// PullRequestPoller is an optional VCS extension probed by type assertion that reads pull-request and
// issue-comment changes for outbound-only triggering. Implementations are stateless and safe for
// concurrent use; the caller owns every cursor and ETag.
type PullRequestPoller interface {
	// ListOpenPullRequests returns open pull requests, most recently updated first, up to the page cap.
	// Meta.Truncated reports that older open pull requests were not returned.
	ListOpenPullRequests(ctx context.Context, repo string) (PullRequestList, error)
	// ListPullRequestsUpdatedSince returns whole pages of pull requests in any state, most recently
	// updated first, until a page ends with an item updated before since or the page cap is reached
	// (Meta.Truncated). A matching etag yields Meta.NotModified and no items.
	ListPullRequestsUpdatedSince(ctx context.Context, repo string, since time.Time, etag string) (PullRequestList, error)
	// ListIssueCommentsSince returns conversation comments on issues and pull requests updated at or
	// after since, in ascending update order. A matching etag yields Meta.NotModified and no items.
	ListIssueCommentsSince(ctx context.Context, repo string, since time.Time, etag string) (IssueCommentList, error)
	// GetPullRequest returns the live state of one pull request.
	GetPullRequest(ctx context.Context, repo string, prNumber int) (*PolledPR, error)
}

// SandboxRunner launches a single isolated sandbox executing review-kit run against the controller sandbox API.
type SandboxRunner interface {
	Run(ctx context.Context, spec SandboxSpec) error
}

// ContextProvider contributes files into the sandbox context directory (/workspace/.review/in).
// inputs key: file path relative to /workspace/.review/in; value: raw file bytes.
type ContextProvider interface {
	Contribute(ctx context.Context, run *RunRecord, inputs map[string][]byte) error
}

// UpstreamProvider constructs authoritative upstream inference requests for OpenAI-compatible backends.
// payload key: allowlisted OpenAI request JSON field name; value: sanitized JSON value.
type UpstreamProvider interface {
	Build(claims *reviewv1.TaskClaims, api string, payload map[string]any) (UpstreamRequest, error)
}
