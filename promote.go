package main

// Daily promotion: when nothing is working and the work account has quota
// to spare, move the most important never-worked backlog card to To Do.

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
)

const backlogColumn = "backlog"

var errPromotionRunning = errors.New("promotion already running")

// errHeld marks every reason a pass decides not to promote: something is
// working, the day is claimed, quota is short, no card qualifies. A hold is
// an answer, not a failure: runPromotion logs it at Info, and only other
// errors as failures.
var errHeld = errors.New("promotion held")

func hold(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errHeld, fmt.Sprintf(format, args...))
}

// promoteAccepted is the body POST /promote answers with. The kaneo-promote
// CronJob in homelab checks for it.
const promoteAccepted = "promotion accepted"

// promotion is what one pass found. card describes the promoted card - or,
// in a dry run, the one it would promote - and is set only when promote
// returns no error. usage is set whenever the pass read it, whatever the
// outcome.
type promotion struct {
	card  string
	usage *claudeUsage
}

// promote is one daily pass over every configured board. The boards share
// the session pods, so "nothing is working" must hold on all of them, and the
// one card promoted is the best across all of them. Cheap checks run before
// the pods are woken. It returns an errHeld error when it decides not to
// promote, errPromotionRunning if another pass holds the lock, and any other
// error for something it could not find out; it never promotes on a guess.
func (d *dispatcher) promote(ctx context.Context, dryRun bool) (promotion, error) {
	if !d.promoteMu.TryLock() {
		return promotion{}, errPromotionRunning
	}
	defer d.promoteMu.Unlock()

	backlogs, err := d.idleBoards(ctx)
	if err != nil {
		return promotion{}, err
	}
	if err := d.unclaimedToday(ctx); err != nil {
		return promotion{}, err
	}
	next, err := bestCandidate(ctx, backlogs)
	if err != nil {
		return promotion{}, err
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
			return promotion{}, hold("%s is running a stage", pod)
		}
	}
	usage, err := d.usage(ctx, routes[authorColumn].pod())
	if err != nil {
		return promotion{}, err
	}
	report := promotion{usage: &usage}
	if !usage.allows(d.minRemaining) {
		return report, hold("work account has %.0f%% or less of a window left", d.minRemaining*100)
	}

	// Waking and probing take minutes. Read the boards and stages again so
	// the move acts on a fresh "nothing is working", not the one from before.
	// Kaneo has no conditional writes, so a drag in the milliseconds left
	// can still land beside the promoted card; the queue runs both in turn.
	if _, err := d.idleBoards(ctx); err != nil {
		return report, err
	}
	if dryRun {
		report.card = next.detail
		return report, nil
	}
	// The day is read again here, not at the start: a pass that began just
	// before midnight claims the day it moves the card in. The claim stands
	// whatever the move does: at most one attempt a day.
	if err := d.claimPromotion(ctx, d.today(), next.card.ID); err != nil {
		if errors.Is(err, errAlreadyPromoted) {
			return report, hold("already promoted today")
		}
		return report, err
	}
	_, err = next.scope.moveTicket(ctx, next.card.ID, backlogColumn, "backlog-promoted", *next.card.queueVisit, false)
	if errors.Is(err, errCardChanged) || errors.Is(err, errWorkflowBlocked) {
		// Someone moved the card while the pods woke, or an earlier move of it
		// is unresolved. Both are expected, not failures.
		return report, hold("%s changed before it could be moved", next.detail)
	}
	if err != nil {
		return report, err
	}
	report.card = next.detail
	return report, nil
}

// unclaimedToday holds the pass if today's promotion is already claimed.
func (d *dispatcher) unclaimedToday(ctx context.Context) error {
	last, err := d.lastPromotion(ctx)
	if err != nil {
		return err
	}
	if last.Day == d.today() {
		return hold("already promoted today (%s)", last.Card)
	}
	return nil
}

type projectBacklog struct {
	scope *projectDispatcher
	cards []card
}

// idleBoards reads everything "nothing is working" depends on: open stage
// commands, then every configured board. It returns an errHeld error naming
// the first thing found working; otherwise every board's Backlog column.
func (d *dispatcher) idleBoards(ctx context.Context) ([]projectBacklog, error) {
	cm, err := d.commandStore(ctx)
	if err != nil {
		return nil, err
	}
	for _, column := range slices.Sorted(maps.Keys(routes)) {
		st := routes[column]
		err := d.stageAvailable(cm, "", st.name())
		if errors.Is(err, errPodBusy) {
			return nil, hold("%s stage holds an open command", st.name())
		}
		if err != nil {
			return nil, err
		}
	}
	var backlogs []projectBacklog
	for _, config := range d.projects {
		scope, err := d.projectScope(config)
		if err != nil {
			return nil, err
		}
		cards, err := scope.idleBacklog(ctx)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", scope.project, err)
		}
		backlogs = append(backlogs, projectBacklog{scope, cards})
	}
	return backlogs, nil
}

// idleBacklog reads one board and returns its Backlog column, or an
// errHeld error naming the first card in an active column.
func (d *projectDispatcher) idleBacklog(ctx context.Context) ([]card, error) {
	var b board
	if err := d.kaneo(ctx, "/task/tasks/"+url.PathEscape(d.project), &b); err != nil {
		return nil, err
	}
	if err := d.flow.validateBoard(b); err != nil {
		return nil, err
	}
	var backlog []card
	for _, col := range b.Data.Columns {
		if _, active := d.flow.sweep(col.Slug); active && len(col.Tasks) > 0 {
			return nil, hold("pipeline busy: %s is in %s", col.Tasks[0].name(), col.Slug)
		}
		if col.Slug == backlogColumn {
			backlog = col.Tasks
		}
	}
	return backlog, nil
}

// bestCandidate returns the card to promote: the first eligible card of the
// highest priority that has one, oldest first within it, or an errHeld error
// when no card qualifies. Priority is on the board already, while
// eligibility and the FIFO clock each cost Kaneo reads, so it checks one
// priority at a time and never reads a lower priority's cards when a higher
// one has work.
func bestCandidate(ctx context.Context, backlogs []projectBacklog) (queuedCard, error) {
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
			next, err := w.scope.promotionCandidate(ctx, w.card)
			if errors.Is(err, errWorkflowBlocked) {
				slog.Info("promote skip", "project", w.scope.project, "card", w.card.name(), "reason", err)
				continue
			}
			if err != nil {
				return queuedCard{}, fmt.Errorf("%s: %s: %w", w.scope.project, w.card.name(), err)
			}
			queue = append(queue, next)
		}
		if len(queue) > 0 {
			return slices.MinFunc(queue, compareQueuedCards), nil
		}
	}
	return queuedCard{}, hold("no eligible backlog card")
}

// promotionCandidate returns the card's queue entry, or an
// errWorkflowBlocked error saying why it is not eligible. Only cards that
// have never moved past To Do qualify: a card that failed back to Backlog
// was worked, and promoting it would retry a failure every day. A human
// moving it to To Do is still the way to retry. The card's own Kaneo history
// decides, so nothing the dispatcher stores or archives can change it.
func (d *projectDispatcher) promotionCandidate(ctx context.Context, c card) (queuedCard, error) {
	work, err := d.cardHistory(ctx, c.ID)
	if err != nil {
		return queuedCard{}, err
	}
	if work.pastToDo {
		return queuedCard{}, blocked("it has moved past To Do before")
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
	entered, err := work.clock(c)
	if err != nil {
		// A card nothing dates cannot take its place in the queue; it is
		// skipped rather than stopping every other card's promotion.
		return queuedCard{}, blocked("%v", err)
	}
	label := c.Priority
	if label == "" {
		label = "no-priority"
	}
	detail := fmt.Sprintf("%s: %s (%s, %s): backlog -> %s", d.project, c.name(), repo, label, authorColumn)
	return d.queueEntry(c, backlogColumn, routes[authorColumn], repo, work, entered, detail), nil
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
	case errors.Is(err, errHeld):
		slog.Info("promotion held", append(attrs, "reason", err)...)
	case err != nil:
		slog.Error("promotion failed", append(attrs, "err", err)...)
	default:
		slog.Info("promoted", append(attrs, "card", p.card)...)
	}
}
