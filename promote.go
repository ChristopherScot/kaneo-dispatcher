package main

// Daily promotion: when nothing is working and the work account has quota
// to spare, move the most important untouched backlog card to To Do.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"time"
)

const backlogColumn = "backlog"

var errPromotionRunning = errors.New("promotion already running")

// promotion is what one pass decided. Exactly one of promoted and held is
// set; held says why nothing moved, as a human reads it in the log.
type promotion struct {
	promoted string
	held     string
	usage    *claudeUsage
}

// promote is one daily pass over every configured board. The boards share
// the session pods, so "nothing is working" must hold on all of them, and the
// one card promoted is the best across all of them. Checks run cheapest
// first, so an obviously busy board never wakes the pods. An error is
// something the pass could not find out; it never promotes on a guess.
func (d *dispatcher) promote(ctx context.Context, dryRun bool) (promotion, error) {
	if !d.promoteMu.TryLock() {
		return promotion{}, errPromotionRunning
	}
	defer d.promoteMu.Unlock()

	cm, err := d.commandStore(ctx)
	if err != nil {
		return promotion{}, err
	}
	for _, st := range routes {
		if err := d.stageAvailable(cm, "", st.name()); err != nil {
			return promotion{held: fmt.Sprintf("%s stage holds an open command", st.name())}, nil
		}
	}

	var queue []queuedCard
	for _, config := range d.projects {
		scope, err := d.projectScope(config)
		if err != nil {
			return promotion{}, err
		}
		backlog, busy, err := scope.idleBacklog(ctx)
		if err != nil {
			return promotion{}, fmt.Errorf("%s: %w", scope.project, err)
		}
		if busy != "" {
			return promotion{held: scope.project + ": " + busy}, nil
		}
		for _, c := range backlog {
			next, why, err := scope.promotionCandidate(ctx, c, cm.Data)
			if err != nil {
				return promotion{}, fmt.Errorf("%s: %s: %w", scope.project, c.name(), err)
			}
			if why != "" {
				slog.Info("promote skip", "project", scope.project, "card", c.name(), "reason", why)
				continue
			}
			queue = append(queue, next)
		}
	}
	if len(queue) == 0 {
		return promotion{held: "no eligible backlog card"}, nil
	}
	slices.SortFunc(queue, compareQueuedCards)
	next := queue[0]

	// The usage probe runs in a session pod, so the pods must be awake. The
	// pod locks are the last word on idleness: a worker whose card a human
	// moved away is still running.
	if err := d.wake(ctx); err != nil {
		return promotion{}, fmt.Errorf("wake: %w", err)
	}
	for _, pod := range routedPods() {
		busy, err := d.podIsBusy(ctx, pod)
		if err != nil {
			return promotion{}, err
		}
		if busy {
			return promotion{held: pod + " is running a stage"}, nil
		}
	}
	usage, err := d.usage(ctx, routes[authorColumn].pod())
	if err != nil {
		return promotion{}, err
	}
	if !usage.allows(d.minRemaining) {
		return promotion{usage: &usage, held: fmt.Sprintf("work account has %.0f%% or less of a window left", d.minRemaining*100)}, nil
	}

	moved, err := next.scope.moveTicket(ctx, next.card.ID, backlogColumn, "backlog-promoted", *next.card.queueVisit, dryRun)
	if err != nil {
		return promotion{usage: &usage}, err
	}
	if !moved {
		return promotion{usage: &usage, held: next.detail + " changed before it could be moved"}, nil
	}
	return promotion{usage: &usage, promoted: next.detail}, nil
}

// idleBacklog reads one board. busy names the first card in an active
// column; otherwise backlog is the board's Backlog column.
func (d *projectDispatcher) idleBacklog(ctx context.Context) (backlog []card, busy string, err error) {
	var b board
	if err := d.kaneo(ctx, "/task/tasks/"+url.PathEscape(d.project), &b); err != nil {
		return nil, "", err
	}
	if err := d.flow.validateBoard(b); err != nil {
		return nil, "", err
	}
	for _, col := range b.Data.Columns {
		if _, active := d.flow.sweep(col.Slug); active && len(col.Tasks) > 0 {
			return nil, fmt.Sprintf("pipeline busy: %s is in %s", col.Tasks[0].name(), col.Slug), nil
		}
		if col.Slug == backlogColumn {
			backlog = col.Tasks
		}
	}
	return backlog, "", nil
}

// promotionCandidate says whether a backlog card may be promoted, and if
// not, why. Only cards automation has never touched qualify: author-failed
// returns cards to Backlog, and promoting those would retry a failure
// every day. A human moving a card to To Do is still the way to retry.
func (d *projectDispatcher) promotionCandidate(ctx context.Context, c card, records map[string]string) (queuedCard, string, error) {
	if records[c.ID] != "" || records["move."+c.ID] != "" {
		return queuedCard{}, "automation has worked on it before", nil
	}
	// The same gate a launch passes: manual cards, unmet dependencies and
	// workflow parents and children are not standalone work.
	if err := d.workflowGate(ctx, c.ID); err != nil {
		if errors.Is(err, errWorkflowBlocked) {
			return queuedCard{}, err.Error(), nil
		}
		return queuedCard{}, "", err
	}
	repo, ok, err := d.repoForTask(ctx, c.ID)
	if err != nil {
		return queuedCard{}, "", err
	}
	if !ok {
		return queuedCard{}, "card needs exactly one repo: label", nil
	}
	if err := d.requireRepository(repo); err != nil {
		return queuedCard{}, err.Error(), nil
	}
	priority, err := priorityRank(c.Priority)
	if err != nil {
		return queuedCard{}, "", err
	}
	work, err := d.taskWork(ctx, c.ID, stage{})
	if err != nil {
		return queuedCard{}, "", err
	}
	entered := work.enteredAt
	if entered.IsZero() {
		if entered, err = time.Parse(time.RFC3339Nano, c.CreatedAt); err != nil {
			return queuedCard{}, "", fmt.Errorf("createdAt %q: %w", c.CreatedAt, err)
		}
	}
	// queueVisit is the visit moveTicket checks: zero for a card created
	// straight into Backlog, exactly as taskWork will read it again.
	c.queueVisit = &work.enteredAt
	label := c.Priority
	if label == "" {
		label = "no-priority"
	}
	detail := fmt.Sprintf("%s: %s (%s, %s): backlog -> %s", d.project, c.name(), repo, label, authorColumn)
	return queuedCard{scope: d, card: c, column: backlogColumn, repo: repo, enteredAt: entered, priority: priority, detail: detail}, "", nil
}

// routedPods is every pod a stage runs in, once each.
func routedPods() []string {
	var pods []string
	for _, st := range routes {
		pods = append(pods, st.pod())
	}
	slices.Sort(pods)
	return slices.Compact(pods)
}

// promoteHandler is the daily trigger, behind the same signature as the
// sweep. `?dry` wakes the pods to read usage but moves nothing.
func (d *dispatcher) promoteHandler(w http.ResponseWriter, r *http.Request) {
	if _, ok := d.verifiedBody(w, r); !ok {
		return
	}
	dryRun := r.URL.Query().Has("dry")
	w.WriteHeader(http.StatusAccepted)
	d.detach(r, func(ctx context.Context) { d.runPromotion(ctx, dryRun) })
}

// runPromotion is promote plus its one log line.
func (d *dispatcher) runPromotion(ctx context.Context, dryRun bool) {
	p, err := d.promote(ctx, dryRun)
	if errors.Is(err, errPromotionRunning) {
		slog.Info("promotion already running")
		return
	}
	attrs := []any{"dry_run", dryRun}
	if p.usage != nil {
		attrs = append(attrs, "five_hour_used", p.usage.FiveHour.Utilization, "seven_day_used", p.usage.SevenDay.Utilization)
	}
	switch {
	case err != nil:
		slog.Error("promotion failed", append(attrs, "err", err)...)
	case p.promoted != "":
		slog.Info("promoted", append(attrs, "card", p.promoted)...)
	default:
		slog.Info("promotion held", append(attrs, "reason", p.held)...)
	}
}
