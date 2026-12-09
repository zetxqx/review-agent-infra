package orchestrator

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	reviewv1 "github.com/zetxqx/review-agent-infra/gen/go/review/v1"
	"github.com/zetxqx/review-agent-infra/internal/telemetry"
	"github.com/zetxqx/review-agent-infra/pkg/contract"
)

const (
	defaultTriggerPollInterval = 30 * time.Second
	rateLimitBaseBackoff       = 30 * time.Second
	maxPollBackoff             = 5 * time.Minute
	maxRateLimitResetSleep     = time.Hour
	lowQuotaDoubleThreshold    = 500
	lowQuotaPauseThreshold     = 100
)

type repoPollState struct {
	initialized          bool
	baselineComplete     bool
	baselineAt           time.Time
	openPRs              map[int]contract.PolledPR
	prWatermark          time.Time
	commentSince         time.Time
	commentCreatedCutoff time.Time
	seenComments         map[int64]time.Time
	prETag               string
	commentETag          string
	backoffUntil         time.Time
}

type TriggerPoller struct {
	orch   *Orchestrator
	poller contract.PullRequestPoller
	repos  []string
	tel    *telemetry.Registry
	// key: repository "owner/repo" slug; value: per-repository snapshot and polling cursors
	states map[string]*repoPollState
	now    func() time.Time
	sleep  func(context.Context, time.Duration) bool
}

func NewTriggerPoller(orch *Orchestrator, poller contract.PullRequestPoller, repos []string, tel *telemetry.Registry) *TriggerPoller {
	nowFn := time.Now
	if orch != nil && orch.cfg.Now != nil {
		nowFn = orch.cfg.Now
	}
	if tel == nil && orch != nil {
		tel = orch.telemetry
	}
	// key: repository "owner/repo" slug; value: per-repository snapshot and polling cursors
	states := make(map[string]*repoPollState, len(repos))
	clonedRepos := make([]string, 0, len(repos))
	for _, r := range repos {
		if r == "" {
			continue
		}
		if _, exists := states[r]; exists {
			continue
		}
		clonedRepos = append(clonedRepos, r)
		states[r] = &repoPollState{
			openPRs:      make(map[int]contract.PolledPR),
			seenComments: make(map[int64]time.Time),
		}
	}
	return &TriggerPoller{
		orch:   orch,
		poller: poller,
		repos:  clonedRepos,
		tel:    tel,
		states: states,
		now:    nowFn,
		sleep:  defaultPollSleep,
	}
}

type pollTickQuota struct {
	hasRemaining bool
	remaining    int
	resetAt      time.Time
}

func (p *TriggerPoller) Run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = defaultTriggerPollInterval
	}
	rateLimitAttempts := 0
	for {
		if ctx.Err() != nil {
			return
		}
		quota, rlErr, _ := p.pollTick(ctx)
		if ctx.Err() != nil {
			return
		}

		var sleepDur time.Duration
		if rlErr != nil {
			now := p.now()
			switch {
			case rlErr.RetryAfter > 0:
				sleepDur = min(rlErr.RetryAfter, maxRateLimitResetSleep)
			case rlErr.Primary && !rlErr.ResetAt.IsZero() && rlErr.ResetAt.After(now):
				sleepDur = min(rlErr.ResetAt.Sub(now), maxRateLimitResetSleep)
			default:
				shift := min(rateLimitAttempts, 4)
				sleepDur = min(rateLimitBaseBackoff<<shift, maxPollBackoff)
			}
			rateLimitAttempts++
		} else {
			rateLimitAttempts = 0
			sleepDur = interval
			now := p.now()
			if quota.hasRemaining {
				if quota.remaining < lowQuotaPauseThreshold && !quota.resetAt.IsZero() && quota.resetAt.After(now) {
					if pause := quota.resetAt.Sub(now); pause > sleepDur {
						sleepDur = pause
					}
				} else if quota.remaining < lowQuotaDoubleThreshold {
					if doubled := min(interval*2, maxPollBackoff); doubled > sleepDur {
						sleepDur = doubled
					}
				}
			}
		}

		if !p.sleep(ctx, sleepDur) {
			return
		}
	}
}

func (p *TriggerPoller) PollOnce(ctx context.Context) error {
	_, rlErr, firstErr := p.pollTick(ctx)
	if rlErr != nil {
		return rlErr
	}
	return firstErr
}

func (p *TriggerPoller) pollTick(ctx context.Context) (pollTickQuota, *contract.RateLimitError, error) {
	var quota pollTickQuota
	var firstErr error
	now := p.now()

	for _, repo := range p.repos {
		if ctx.Err() != nil {
			return quota, nil, ctx.Err()
		}
		st := p.states[repo]
		if !st.backoffUntil.IsZero() && now.Before(st.backoffUntil) {
			continue
		}
		meta, err := p.pollRepo(ctx, repo)
		if meta.Remaining >= 0 {
			quota.hasRemaining = true
			quota.remaining = meta.Remaining
			if !meta.ResetAt.IsZero() {
				quota.resetAt = meta.ResetAt
			}
		}
		if err != nil {
			var rlErr *contract.RateLimitError
			if errors.As(err, &rlErr) {
				return quota, rlErr, err
			}
			if isPermanentRepoError(err) {
				slog.Error("permanent error polling repository; backing off", "repo", repo, "backoff", maxPollBackoff, "error", err)
				st.backoffUntil = p.now().Add(maxPollBackoff)
			} else {
				slog.Warn("transient error polling repository", "repo", repo, "error", err)
			}
			if firstErr == nil {
				firstErr = err
			}
		} else {
			st.backoffUntil = time.Time{}
		}
	}
	return quota, nil, firstErr
}

func (p *TriggerPoller) pollRepo(ctx context.Context, repo string) (contract.PollMeta, error) {
	st := p.states[repo]
	if !st.initialized {
		return p.runBaseline(ctx, repo, st)
	}

	commentsList, err := p.poller.ListIssueCommentsSince(ctx, repo, st.commentSince, st.commentETag)
	p.recordRequestTelemetry(repo, "comments", commentsList.Meta, err)
	if err != nil {
		return commentsList.Meta, err
	}

	prList, err := p.poller.ListPullRequestsUpdatedSince(ctx, repo, st.prWatermark, st.prETag)
	p.recordRequestTelemetry(repo, "pulls", prList.Meta, err)
	if err != nil {
		return mergePollMeta(commentsList.Meta, prList.Meta), err
	}

	meta := mergePollMeta(commentsList.Meta, prList.Meta)

	if !prList.Meta.NotModified {
		if prList.Meta.Truncated {
			p.tel.IncPollTruncated(repo)
			slog.Warn("pull request poll truncated at page cap", "repo", repo, "watermark", st.prWatermark)
		}
		if err := p.applyPRTransitions(ctx, repo, st, prList.Items); err != nil {
			st.prETag = ""
			return meta, err
		}
		st.prETag = prList.Meta.ETag
	} else if prList.Meta.ETag != "" {
		st.prETag = prList.Meta.ETag
	}

	if err := p.processComments(ctx, repo, st, commentsList); err != nil {
		return meta, err
	}

	p.tel.SetPollLastSuccess(repo, p.now())
	return meta, nil
}

func (p *TriggerPoller) runBaseline(ctx context.Context, repo string, st *repoPollState) (contract.PollMeta, error) {
	list, err := p.poller.ListOpenPullRequests(ctx, repo)
	p.recordRequestTelemetry(repo, "pulls_open", list.Meta, err)
	if err != nil {
		return list.Meta, err
	}
	if list.Meta.Truncated {
		p.tel.IncPollTruncated(repo)
		slog.Warn("baseline pull request sweep truncated at page cap", "repo", repo, "count", len(list.Items))
	}

	serverDate := list.Meta.ServerDate
	if serverDate.IsZero() {
		serverDate = p.now().UTC()
	}
	openPRs := make(map[int]contract.PolledPR, len(list.Items))
	var newestUpdated time.Time
	for _, pr := range list.Items {
		if !strings.EqualFold(pr.State, "closed") {
			openPRs[pr.Number] = pr
		}
		if pr.UpdatedAt.After(newestUpdated) {
			newestUpdated = pr.UpdatedAt
		}
	}
	if newestUpdated.IsZero() {
		newestUpdated = serverDate
	}

	st.openPRs = openPRs
	st.baselineComplete = !list.Meta.Truncated
	st.baselineAt = serverDate
	st.prWatermark = newestUpdated
	st.commentSince = serverDate
	st.commentCreatedCutoff = serverDate
	st.seenComments = make(map[int64]time.Time)
	st.initialized = true

	p.tel.SetPollLastSuccess(repo, p.now())
	return list.Meta, nil
}

func (p *TriggerPoller) applyPRTransitions(ctx context.Context, repo string, st *repoPollState, items []contract.PolledPR) error {
	ordered := slices.Clone(items)
	slices.SortStableFunc(ordered, func(a, b contract.PolledPR) int {
		if !a.UpdatedAt.Equal(b.UpdatedAt) {
			if a.UpdatedAt.Before(b.UpdatedAt) {
				return -1
			}
			return 1
		}
		if a.Number < b.Number {
			return -1
		}
		if a.Number > b.Number {
			return 1
		}
		return 0
	})

	newestUpdated := st.prWatermark
	for _, pr := range ordered {
		if pr.UpdatedAt.After(newestUpdated) {
			newestUpdated = pr.UpdatedAt
		}
		prev, inSnap := st.openPRs[pr.Number]
		if strings.EqualFold(pr.State, "closed") {
			if !inSnap {
				continue
			}
			ev := &reviewv1.ReviewEvent{
				EventId:     "",
				EventKind:   reviewv1.EventKind_EVENT_KIND_CLOSE,
				Source:      reviewv1.TriggerSource_TRIGGER_SOURCE_GITHUB,
				Repo:        repo,
				PrNumber:    int32(pr.Number),
				BaseSha:     pr.BaseSHA,
				HeadSha:     pr.HeadSHA,
				Author:      pr.Author,
				TriggeredBy: pr.Author,
			}
			if _, err := p.orch.HandleEvent(ctx, ev); err != nil {
				return err
			}
			p.tel.IncPollEvent(repo, "close")
			delete(st.openPRs, pr.Number)
			continue
		}

		if inSnap {
			if pr.HeadSHA != prev.HeadSHA || (prev.Draft && !pr.Draft) {
				ev := buildAutoReviewEvent(repo, pr)
				if _, err := p.orch.HandleEvent(ctx, ev); err != nil {
					return err
				}
				p.tel.IncPollEvent(repo, "auto")
			}
			st.openPRs[pr.Number] = pr
			continue
		}

		if pr.Draft {
			st.openPRs[pr.Number] = pr
			continue
		}
		if !st.baselineComplete && !pr.CreatedAt.IsZero() && pr.CreatedAt.Before(st.baselineAt) {
			st.openPRs[pr.Number] = pr
			continue
		}

		ev := buildAutoReviewEvent(repo, pr)
		if _, err := p.orch.HandleEvent(ctx, ev); err != nil {
			return err
		}
		p.tel.IncPollEvent(repo, "auto")
		st.openPRs[pr.Number] = pr
	}

	st.prWatermark = newestUpdated
	return nil
}

func (p *TriggerPoller) processComments(ctx context.Context, repo string, st *repoPollState, list contract.IssueCommentList) error {
	if !list.Meta.NotModified && list.Meta.Truncated {
		p.tel.IncPollTruncated(repo)
		slog.Warn("issue comment poll truncated at page cap", "repo", repo, "since", st.commentSince)
	}

	if !list.Meta.NotModified && len(list.Items) > 0 {
		ordered := slices.Clone(list.Items)
		slices.SortStableFunc(ordered, func(a, b contract.PolledComment) int {
			if !a.UpdatedAt.Equal(b.UpdatedAt) {
				if a.UpdatedAt.Before(b.UpdatedAt) {
					return -1
				}
				return 1
			}
			if a.ID < b.ID {
				return -1
			}
			if a.ID > b.ID {
				return 1
			}
			return 0
		})

		newSince := st.commentSince
		for _, c := range ordered {
			if c.CreatedAt.Before(st.commentCreatedCutoff) {
				if c.UpdatedAt.After(newSince) {
					newSince = c.UpdatedAt
				}
				continue
			}
			if _, seen := st.seenComments[c.ID]; seen {
				if c.UpdatedAt.After(newSince) {
					newSince = c.UpdatedAt
				}
				continue
			}
			if c.IsBotAuthor || c.PRNumber <= 0 || !c.IsReviewCommand {
				st.seenComments[c.ID] = c.CreatedAt
				if c.UpdatedAt.After(newSince) {
					newSince = c.UpdatedAt
				}
				continue
			}

			livePR, err := p.poller.GetPullRequest(ctx, repo, c.PRNumber)
			p.recordRequestTelemetry(repo, "pull", contract.PollMeta{Remaining: -1}, err)
			if err != nil {
				if isNotFoundOrGoneError(err) {
					slog.Warn("skipping /review comment on missing pull request", "repo", repo, "pr", c.PRNumber, "comment_id", c.ID, "error", err)
					st.seenComments[c.ID] = c.CreatedAt
					if c.UpdatedAt.After(newSince) {
						newSince = c.UpdatedAt
					}
					continue
				}
				if newSince.After(st.commentSince) {
					st.commentSince = newSince
				}
				st.commentETag = ""
				return err
			}
			if livePR == nil {
				if newSince.After(st.commentSince) {
					st.commentSince = newSince
				}
				st.commentETag = ""
				return errors.New("GetPullRequest returned nil without error")
			}

			ev := buildManualReviewEvent(repo, c, *livePR)
			res, err := p.orch.HandleEvent(ctx, ev)
			if err != nil {
				if newSince.After(st.commentSince) {
					st.commentSince = newSince
				}
				st.commentETag = ""
				return err
			}
			p.tel.IncPollEvent(repo, "manual_command")
			st.seenComments[c.ID] = c.CreatedAt
			if c.UpdatedAt.After(newSince) {
				newSince = c.UpdatedAt
			}
			if res.Allowed && !strings.EqualFold(livePR.State, "closed") {
				st.openPRs[c.PRNumber] = *livePR
			}
		}

		if newSince.After(st.commentSince) {
			st.commentSince = newSince
			st.commentETag = ""
		} else if list.Meta.ETag != "" {
			st.commentETag = list.Meta.ETag
		}
	} else if list.Meta.ETag != "" {
		st.commentETag = list.Meta.ETag
	}

	if !list.Meta.Truncated {
		serverDate := list.Meta.ServerDate
		if serverDate.IsZero() {
			serverDate = p.now().UTC()
		}
		cutoffCandidate := serverDate.Add(-60 * time.Second)
		if cutoffCandidate.After(st.commentCreatedCutoff) {
			st.commentCreatedCutoff = cutoffCandidate
		}
		for id, createdAt := range st.seenComments {
			if createdAt.Before(st.commentCreatedCutoff) {
				delete(st.seenComments, id)
			}
		}
	}
	return nil
}

func buildManualReviewEvent(repo string, c contract.PolledComment, pr contract.PolledPR) *reviewv1.ReviewEvent {
	ev := &reviewv1.ReviewEvent{
		EventId:       "",
		EventKind:     reviewv1.EventKind_EVENT_KIND_REVIEW,
		Source:        reviewv1.TriggerSource_TRIGGER_SOURCE_GITHUB,
		Repo:          repo,
		PrNumber:      int32(c.PRNumber),
		BaseSha:       pr.BaseSHA,
		HeadSha:       pr.HeadSHA,
		IsDraft:       pr.Draft,
		IsBotAuthor:   pr.IsBotAuthor,
		IsFork:        pr.IsFork,
		Author:        pr.Author,
		TriggeredBy:   c.Author,
		IsMaintainer:  c.IsMaintainer,
		TriggerType:   reviewv1.TriggerType_TRIGGER_TYPE_MANUAL_COMMAND,
		ForceRerunSeq: c.ID,
		PrTitle:       pr.Title,
		PrBody:        pr.Body,
	}
	if c.RequestedHarness != "" {
		h := c.RequestedHarness
		ev.RequestedHarness = &h
	}
	return ev
}

func mergePollMeta(prev, cur contract.PollMeta) contract.PollMeta {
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
	return out
}

func httpStatusCode(err error) (int, bool) {
	if err == nil {
		return 0, false
	}
	var rlErr *contract.RateLimitError
	if errors.As(err, &rlErr) {
		return 0, false
	}
	var statusErr interface{ HTTPStatus() int }
	if errors.As(err, &statusErr) {
		return statusErr.HTTPStatus(), true
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, ": status 403:"):
		return http.StatusForbidden, true
	case strings.Contains(msg, ": status 404:"):
		return http.StatusNotFound, true
	case strings.Contains(msg, ": status 410:"):
		return http.StatusGone, true
	default:
		return 0, false
	}
}

func isNotFoundOrGoneError(err error) bool {
	code, ok := httpStatusCode(err)
	return ok && (code == http.StatusNotFound || code == http.StatusGone)
}

func isPermanentRepoError(err error) bool {
	code, ok := httpStatusCode(err)
	return ok && (code == http.StatusForbidden || code == http.StatusNotFound)
}

func defaultPollSleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
func buildAutoReviewEvent(repo string, pr contract.PolledPR) *reviewv1.ReviewEvent {
	return &reviewv1.ReviewEvent{
		EventId:      "",
		EventKind:    reviewv1.EventKind_EVENT_KIND_REVIEW,
		Source:       reviewv1.TriggerSource_TRIGGER_SOURCE_GITHUB,
		Repo:         repo,
		PrNumber:     int32(pr.Number),
		BaseSha:      pr.BaseSHA,
		HeadSha:      pr.HeadSHA,
		IsDraft:      pr.Draft,
		IsBotAuthor:  pr.IsBotAuthor,
		IsFork:       pr.IsFork,
		Author:       pr.Author,
		TriggeredBy:  pr.Author,
		IsMaintainer: pr.IsMaintainer,
		TriggerType:  reviewv1.TriggerType_TRIGGER_TYPE_AUTO,
		PrTitle:      pr.Title,
		PrBody:       pr.Body,
	}
}

func (p *TriggerPoller) recordRequestTelemetry(repo, endpoint string, meta contract.PollMeta, err error) {
	status := "200"
	switch {
	case err != nil:
		var rlErr *contract.RateLimitError
		if errors.As(err, &rlErr) {
			status = "rate_limited"
		} else {
			status = "error"
		}
	case meta.NotModified:
		status = "304"
	}
	p.tel.IncPollRequest(repo, endpoint, status)
	if meta.Remaining >= 0 {
		p.tel.SetGitHubRateLimitRemaining(meta.Remaining)
	}
}
