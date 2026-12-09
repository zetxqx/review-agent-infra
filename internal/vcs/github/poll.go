package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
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

func (p *Plugin) ListOpenPullRequests(ctx context.Context, repo string) (contract.PullRequestList, error) {
	return p.listPullRequestsPages(ctx, repo, "open", time.Time{}, "", false)
}

func (p *Plugin) ListPullRequestsUpdatedSince(ctx context.Context, repo string, since time.Time, etag string) (contract.PullRequestList, error) {
	return p.listPullRequestsPages(ctx, repo, "all", since, etag, true)
}

func (p *Plugin) listPullRequestsPages(
	ctx context.Context,
	repo string,
	state string,
	since time.Time,
	etag string,
	stopBeforeSince bool,
) (contract.PullRequestList, error) {
	owner, name, err := splitOwnerRepo(repo)
	if err != nil {
		return contract.PullRequestList{}, err
	}
	canonicalRepo := owner + "/" + name
	var items []contract.PolledPR
	combinedMeta := contract.PollMeta{Remaining: -1}

	for page := 1; page <= maxListPages; page++ {
		pageETag := ""
		if page == 1 {
			pageETag = etag
		}
		urlPath := fmt.Sprintf(
			"/repos/%s/%s/pulls?state=%s&sort=updated&direction=desc&per_page=%d&page=%d",
			owner, name, state, listPageSize, page,
		)
		raw, meta, err := p.doPollGet(ctx, canonicalRepo, urlPath, pageETag)
		combinedMeta = mergePollMeta(combinedMeta, meta, page == 1)
		if err != nil {
			return contract.PullRequestList{Meta: combinedMeta}, err
		}
		if meta.NotModified {
			combinedMeta.NotModified = true
			return contract.PullRequestList{Meta: combinedMeta}, nil
		}
		var batch []ghPullRequest
		if err := json.Unmarshal(raw, &batch); err != nil {
			return contract.PullRequestList{Meta: combinedMeta}, err
		}
		for _, pr := range batch {
			items = append(items, normalizePolledPR(canonicalRepo, pr))
		}
		if len(batch) < listPageSize {
			break
		}
		if stopBeforeSince && !since.IsZero() && batch[len(batch)-1].UpdatedAt.Before(since) {
			break
		}
		if page == maxListPages {
			combinedMeta.Truncated = true
		}
	}
	return contract.PullRequestList{Items: items, Meta: combinedMeta}, nil
}

type ghIssueCommentListItem struct {
	ID                int64     `json:"id"`
	HTMLURL           string    `json:"html_url"`
	Body              string    `json:"body"`
	AuthorAssociation string    `json:"author_association"`
	User              ghUser    `json:"user"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
}

func (p *Plugin) ListIssueCommentsSince(ctx context.Context, repo string, since time.Time, etag string) (contract.IssueCommentList, error) {
	owner, name, err := splitOwnerRepo(repo)
	if err != nil {
		return contract.IssueCommentList{}, err
	}
	canonicalRepo := owner + "/" + name
	var items []contract.PolledComment
	combinedMeta := contract.PollMeta{Remaining: -1}

	sinceParam := ""
	if !since.IsZero() {
		sinceParam = "&since=" + url.QueryEscape(since.UTC().Format(time.RFC3339))
	}

	for page := 1; page <= maxListPages; page++ {
		pageETag := ""
		if page == 1 {
			pageETag = etag
		}
		urlPath := fmt.Sprintf(
			"/repos/%s/%s/issues/comments?sort=updated&direction=asc&per_page=%d&page=%d%s",
			owner, name, listPageSize, page, sinceParam,
		)
		raw, meta, err := p.doPollGet(ctx, canonicalRepo, urlPath, pageETag)
		combinedMeta = mergePollMeta(combinedMeta, meta, page == 1)
		if err != nil {
			return contract.IssueCommentList{Meta: combinedMeta}, err
		}
		if meta.NotModified {
			combinedMeta.NotModified = true
			return contract.IssueCommentList{Meta: combinedMeta}, nil
		}
		var batch []ghIssueCommentListItem
		if err := json.Unmarshal(raw, &batch); err != nil {
			return contract.IssueCommentList{Meta: combinedMeta}, err
		}
		for _, item := range batch {
			items = append(items, normalizePolledComment(item))
		}
		if len(batch) < listPageSize {
			break
		}
		if page == maxListPages {
			combinedMeta.Truncated = true
		}
	}
	return contract.IssueCommentList{Items: items, Meta: combinedMeta}, nil
}

func normalizePolledComment(item ghIssueCommentListItem) contract.PolledComment {
	matched, requestedHarness := parseReviewCommand(item.Body)
	return contract.PolledComment{
		ID:               item.ID,
		PRNumber:         extractPRNumberFromCommentHTMLURL(item.HTMLURL),
		Author:           item.User.Login,
		IsBotAuthor:      isBotUser(item.User),
		IsMaintainer:     isMaintainerAssociation(item.AuthorAssociation),
		IsReviewCommand:  matched,
		RequestedHarness: requestedHarness,
		CreatedAt:        item.CreatedAt,
		UpdatedAt:        item.UpdatedAt,
	}
}

func extractPRNumberFromCommentHTMLURL(rawURL string) int {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return 0
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) < 2 || parts[len(parts)-2] != "pull" {
		return 0
	}
	numStr := parts[len(parts)-1]
	n, err := strconv.Atoi(numStr)
	if err != nil || n <= 0 || strconv.Itoa(n) != numStr {
		return 0
	}
	return n
}

func (p *Plugin) GetPullRequest(ctx context.Context, repo string, prNumber int) (*contract.PolledPR, error) {
	if prNumber <= 0 {
		return nil, fmt.Errorf("invalid pull request number %d", prNumber)
	}
	owner, name, err := splitOwnerRepo(repo)
	if err != nil {
		return nil, err
	}
	canonicalRepo := owner + "/" + name
	pr, err := p.fetchPullRequest(ctx, canonicalRepo, prNumber)
	if err != nil {
		return nil, err
	}
	normalized := normalizePolledPR(canonicalRepo, *pr)
	return &normalized, nil
}

func normalizePolledPR(repo string, pr ghPullRequest) contract.PolledPR {
	isFork := true
	if pr.Head.Repo != nil {
		isFork = pr.Head.Repo.Fork || !strings.EqualFold(pr.Head.Repo.FullName, repo)
	}
	return contract.PolledPR{
		Repo:         repo,
		Number:       pr.Number,
		State:        strings.ToLower(strings.TrimSpace(pr.State)),
		Draft:        pr.Draft,
		Title:        pr.Title,
		Body:         pr.Body,
		BaseSHA:      pr.Base.SHA,
		HeadSHA:      pr.Head.SHA,
		Author:       pr.User.Login,
		IsBotAuthor:  isBotUser(pr.User),
		IsFork:       isFork,
		IsMaintainer: isMaintainerAssociation(pr.AuthorAssociation),
		CreatedAt:    pr.CreatedAt,
		UpdatedAt:    pr.UpdatedAt,
	}
}

func mergePollMeta(prev, cur contract.PollMeta, firstPage bool) contract.PollMeta {
	out := prev
	if cur.Remaining >= 0 {
		out.Remaining = cur.Remaining
	}
	if !cur.ResetAt.IsZero() {
		out.ResetAt = cur.ResetAt
	}
	if !cur.ServerDate.IsZero() {
		out.ServerDate = cur.ServerDate
	}
	if firstPage && cur.ETag != "" {
		out.ETag = cur.ETag
	}
	return out
}

func isSecondaryRateLimitBody(msg string) bool {
	lower := strings.ToLower(msg)
	return strings.Contains(lower, "secondary rate limit") ||
		strings.Contains(lower, "rate limit exceeded") ||
		strings.Contains(lower, "abuse detection mechanism")
}
