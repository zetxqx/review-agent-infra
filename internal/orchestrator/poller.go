package orchestrator

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	reviewv1 "github.com/zetxqx/review-agent-infra/gen/go/review/v1"
	"github.com/zetxqx/review-agent-infra/internal/telemetry"
	"github.com/zetxqx/review-agent-infra/pkg/contract"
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
	}
}

func (p *TriggerPoller) PollOnce(ctx context.Context) error {
	var firstErr error
	for _, repo := range p.repos {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if _, err := p.pollRepo(ctx, repo); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (p *TriggerPoller) pollRepo(ctx context.Context, repo string) (contract.PollMeta, error) {
	st := p.states[repo]
	if !st.initialized {
		return p.runBaseline(ctx, repo, st)
	}

	prList, err := p.poller.ListPullRequestsUpdatedSince(ctx, repo, st.prWatermark, st.prETag)
	p.recordRequestTelemetry(repo, "pulls", prList.Meta, err)
	if err != nil {
		return prList.Meta, err
	}

	if !prList.Meta.NotModified {
		if prList.Meta.Truncated {
			p.tel.IncPollTruncated(repo)
			slog.Warn("pull request poll truncated at page cap", "repo", repo, "watermark", st.prWatermark)
		}
		if err := p.applyPRTransitions(ctx, repo, st, prList.Items); err != nil {
			st.prETag = ""
			return prList.Meta, err
		}
		st.prETag = prList.Meta.ETag
	} else if prList.Meta.ETag != "" {
		st.prETag = prList.Meta.ETag
	}

	p.tel.SetPollLastSuccess(repo, p.now())
	return prList.Meta, nil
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
