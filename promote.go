package main

// Daily promotion: when nothing is working and the work account has quota
// to spare, move the most important untouched backlog card to To Do.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
)

const backlogColumn = "backlog"

var errPromotionRunning = errors.New("promotion already running")

// promoteAccepted is the body POST /promote answers with. The kaneo-promote
// CronJob in homelab checks for it.
const promoteAccepted = "promotion accepted"

// promotion is what one pass decided. When promote returns no error, exactly
// one of promoted and held is set; held says why nothing moved, as a human
// reads it in the log.
type promotion struct {
	promoted string
	held     string
	usage    *claudeUsage
}

// promote is one daily pass over every configured board. The boards share
// the session pods, so "nothing is working" must hold on all of them, and the
// one card promoted is the best across all of them. Cheap checks run before
// the pods are woken. An error is something the pass could not find out; it
// never promotes on a guess. If another pass holds the lock, promote returns
// errPromotionRunning and does nothing.
func (d *dispatcher) promote(ctx context.Context, dryRun bool) (promotion, error) {
	if !d.promoteMu.TryLock() {
		return promotion{}, errPromotionRunning
	}
	defer d.promoteMu.Unlock()

	idle, err := d.idleBoards(ctx)
	if err != nil {
		return promotion{}, err
	}
	if idle.held != "" {
		return promotion{held: idle.held}, nil
	}
	promotions, err := d.promotionStore(ctx)
	if err != nil {
		return promotion{}, err
	}
	last, err := lastPromotion(promotions)
	if err != nil {
		return promotion{}, err
	}
	if last == d.today() {
		return promotion{held: "already promoted today"}, nil
	}
	tried := func(id string) bool { return automationTouched(idle.store, id) || attempted(promotions, id) }

	next, found, err := bestCandidate(ctx, idle.backlogs, tried)
	if err != nil {
		return promotion{}, err
	}
	if !found {
		return promotion{held: "no eligible backlog card"}, nil
	}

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

	// Waking and probing take minutes. Read the boards and stages again so
	// the move acts on a fresh "nothing is working", not the one from before.
	// Kaneo has no conditional writes, so a drag in the milliseconds left
	// can still land beside the promoted card; the queue runs both in turn.
	idle, err = d.idleBoards(ctx)
	if err != nil {
		return promotion{usage: &usage}, err
	}
	if idle.held != "" {
		return promotion{usage: &usage, held: idle.held}, nil
	}
	if dryRun {
		return promotion{usage: &usage, promoted: next.detail + " [dry-run]"}, nil
	}
	// The day is read again here, not at the start: a pass that began just
	// before midnight claims the day it moves the card in.
	if err := d.claimPromotion(ctx, d.today()); err != nil {
		if errors.Is(err, errAlreadyPromoted) {
			return promotion{usage: &usage, held: "already promoted today"}, nil
		}
		return promotion{usage: &usage}, err
	}
	// The claim stands whatever the move does: at most one attempt a day.
	_, err = next.scope.moveTicket(ctx, next.card.ID, backlogColumn, "backlog-promoted", *next.card.queueVisit, false)
	if errors.Is(err, errCardChanged) || errors.Is(err, errWorkflowBlocked) {
		// Someone moved the card while the pods woke, or an earlier move of it
		// is unresolved. Both are expected, not failures.
		return promotion{usage: &usage, held: next.detail + " changed before it could be moved"}, nil
	}
	if err != nil {
		return promotion{usage: &usage}, err
	}
	// Recorded only once the card has moved, and only here: the move itself
	// knows nothing of promotion. A failed mark loses only the archive-proof
	// copy of this fact; the card's command records still hold it until the
	// command store is archived.
	if err := d.markAttempted(ctx, next.card.ID); err != nil {
		slog.Error("promoted card not marked as attempted", "card", next.detail, "err", err)
	}
	return promotion{usage: &usage, promoted: next.detail}, nil
}

// bestCandidate returns the card to promote: the first eligible card of the
// highest priority that has one, oldest first within it. Priority is on the
// board already, while eligibility and the FIFO clock each cost Kaneo reads,
// so it checks one priority at a time and never reads a lower priority's
// cards when a higher one has work.
func bestCandidate(ctx context.Context, backlogs []projectBacklog, tried func(id string) bool) (queuedCard, bool, error) {
	type waiting struct {
		scope *projectDispatcher
		card  card
	}
	byPriority := map[int][]waiting{}
	for _, b := range backlogs {
		for _, c := range b.cards {
			rank := priorityRank(c.Priority)
			byPriority[rank] = append(byPriority[rank], waiting{b.scope, c})
		}
	}
	for _, rank := range slices.Sorted(maps.Keys(byPriority)) {
		var queue []queuedCard
		for _, w := range byPriority[rank] {
			next, err := w.scope.promotionCandidate(ctx, w.card, tried)
			if errors.Is(err, errWorkflowBlocked) {
				slog.Info("promote skip", "project", w.scope.project, "card", w.card.name(), "reason", err)
				continue
			}
			if err != nil {
				return queuedCard{}, false, fmt.Errorf("%s: %s: %w", w.scope.project, w.card.name(), err)
			}
			queue = append(queue, next)
		}
		if len(queue) > 0 {
			return slices.MinFunc(queue, compareQueuedCards), true, nil
		}
	}
	return queuedCard{}, false, nil
}

// idleState is one read of everything "nothing is working" depends on.
// held names the first thing found working; otherwise backlogs is every
// configured board's Backlog column and store the command store they were
// read with.
type idleState struct {
	held     string
	store    *corev1.ConfigMap
	backlogs []projectBacklog
}

type projectBacklog struct {
	scope *projectDispatcher
	cards []card
}

func (d *dispatcher) idleBoards(ctx context.Context) (idleState, error) {
	cm, err := d.commandStore(ctx)
	if err != nil {
		return idleState{}, err
	}
	for _, column := range slices.Sorted(maps.Keys(routes)) {
		st := routes[column]
		err := d.stageAvailable(cm, "", st.name())
		if errors.Is(err, errPodBusy) {
			return idleState{held: st.name() + " stage holds an open command"}, nil
		}
		if err != nil {
			return idleState{}, err
		}
	}
	out := idleState{store: cm}
	for _, config := range d.projects {
		scope, err := d.projectScope(config)
		if err != nil {
			return idleState{}, err
		}
		cards, busy, err := scope.idleBacklog(ctx)
		if err != nil {
			return idleState{}, fmt.Errorf("%s: %w", scope.project, err)
		}
		if busy != "" {
			return idleState{held: scope.project + ": " + busy}, nil
		}
		out.backlogs = append(out.backlogs, projectBacklog{scope, cards})
	}
	return out, nil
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

// promotionCandidate returns the card's queue entry, or an
// errWorkflowBlocked error saying why it is not eligible. Only cards
// automation has never touched qualify: author-failed returns cards to
// Backlog, and promoting those would retry a failure every day. A human
// moving a card to To Do is still the way to retry.
func (d *projectDispatcher) promotionCandidate(ctx context.Context, c card, tried func(id string) bool) (queuedCard, error) {
	if tried(c.ID) {
		return queuedCard{}, blocked("automation has worked on it before")
	}
	// The same gate a launch passes: manual cards, unmet dependencies and
	// workflow parents and children are not standalone work.
	if err := d.workflowGate(ctx, c.ID); err != nil {
		return queuedCard{}, err
	}
	repo, ok, err := d.repoForTask(ctx, c.ID)
	if err != nil {
		return queuedCard{}, err
	}
	if !ok {
		return queuedCard{}, blocked("card needs exactly one repo: label")
	}
	if err := d.requireRepository(repo); err != nil {
		return queuedCard{}, err
	}
	priority := priorityRank(c.Priority)
	work, err := d.taskWork(ctx, c.ID, stage{})
	if err != nil {
		return queuedCard{}, err
	}
	entered, err := work.clock(c)
	if err != nil {
		// A card nothing dates cannot take its place in the queue; it is
		// skipped rather than stopping every other card's promotion.
		return queuedCard{}, blocked("%v", err)
	}
	// queueVisit is the visit moveTicket checks: zero for a card created
	// straight into Backlog, exactly as taskWork will read it again.
	c.queueVisit = &work.enteredAt
	label := c.Priority
	if label == "" {
		label = "no-priority"
	}
	detail := fmt.Sprintf("%s: %s (%s, %s): backlog -> %s", d.project, c.name(), repo, label, authorColumn)
	return queuedCard{scope: d, card: c, column: backlogColumn, repo: repo, enteredAt: entered, priority: priority, detail: detail}, nil
}

// today is the UTC day promotions are counted in.
func (d *dispatcher) today() string { return d.clockNow().UTC().Format(time.DateOnly) }

// clockNow is the dispatcher's clock: injected for tests, the wall clock for
// any dispatcher built without one.
func (d *dispatcher) clockNow() time.Time {
	if d.now == nil {
		return time.Now()
	}
	return d.now()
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
// sweep. `?dry` wakes the pods to read usage but claims and moves nothing.
func (d *dispatcher) promoteHandler(w http.ResponseWriter, r *http.Request) {
	if _, ok := d.verifiedBody(w, r); !ok {
		return
	}
	dryRun := r.URL.Query().Has("dry")
	w.WriteHeader(http.StatusAccepted)
	// The body tells the CronJob this route exists: a dispatcher from before
	// promotion answers any POST with 202 too, through its webhook route.
	_, _ = io.WriteString(w, promoteAccepted+"\n")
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
