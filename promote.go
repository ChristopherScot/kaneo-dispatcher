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
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
)

var errPromotionRunning = errors.New("promotion already running")

// errHeld marks every reason a pass decides not to promote: something is
// working, the day is claimed, quota is short, no card qualifies. A hold is
// an answer, not a failure: runPromotion logs it at Info, and only other
// errors as failures.
var errHeld = errors.New("promotion held")

func hold(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errHeld, fmt.Sprintf(format, args...))
}

// promoteAccepted is the body POST /promote answers with. It is a protocol
// constant shared with the kaneo-promote CronJob in homelab, which checks for
// it: change both together.
const promoteAccepted = "promotion accepted"

// promotion is what one pass found. detail describes the promoted card - or,
// in a dry run, the one it would promote - and is set only when promote
// returns no error. usage is set whenever the pass read it, whatever the
// outcome.
type promotion struct {
	detail string
	usage  *claudeUsage
}

// promote is one daily pass over every configured board. The boards share
// the session pods, so "nothing is working" must hold on all of them, and the
// one card promoted is the best across all of them. Cheap checks run before
// the pods are woken. It returns an errHeld error when it decides not to
// promote, errPromotionRunning if another pass holds the lock, and any other
// error for something it could not find out; it never promotes on a guess.
// The returned promotion's usage is valid even when the error is not nil.
func (d *dispatcher) promote(ctx context.Context, dryRun bool) (promotion, error) {
	if !d.promoteMu.TryLock() {
		return promotion{}, errPromotionRunning
	}
	defer d.promoteMu.Unlock()

	backlogs, commands, err := d.idleBacklogs(ctx)
	if err != nil {
		return promotion{}, err
	}
	if err := d.unclaimedToday(ctx); err != nil {
		return promotion{}, err
	}
	next, err := bestCandidate(ctx, backlogs, commands)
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

	// Waking and probing take minutes. Check the boards and stages again so
	// the move acts on a fresh "nothing is working", not the one from before.
	// Kaneo has no conditional writes, so a drag in the milliseconds left
	// can still land beside the promoted card; the queue runs both in turn.
	if _, _, err := d.idleBacklogs(ctx); err != nil {
		return report, err
	}
	// The card's own gate - labels, dependencies, manual - may have changed
	// meanwhile too. A card that no longer qualifies would sit in To Do and
	// hold every later day.
	if _, err := next.scope.promotionCandidate(ctx, next); errors.Is(err, errWorkflowBlocked) {
		return report, hold("%s is no longer eligible: %v", next.detail, err)
	} else if err != nil {
		return report, err
	}
	if dryRun {
		report.detail = next.detail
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
		// is unresolved. Both are expected, not failures; the reason says which.
		return report, hold("%s not moved: %v", next.detail, err)
	}
	if err != nil {
		return report, err
	}
	report.detail = next.detail
	return report, nil
}

// unclaimedToday holds the pass if today's promotion is already claimed.
func (d *dispatcher) unclaimedToday(ctx context.Context) error {
	last, err := d.lastPromotion(ctx)
	if err != nil {
		return err
	}
	if last.Day >= d.today() {
		return hold("already promoted today (%s)", last.CardID)
	}
	return nil
}

type projectBacklog struct {
	scope *projectDispatcher
	cards []card
}

// idleBacklogs checks that nothing is working - no stage holds an open
// command, no configured board has queued or active worker tickets - and returns
// every board's Backlog column with the command store it read. It returns an
// errHeld error naming the first thing found working.
func (d *dispatcher) idleBacklogs(ctx context.Context) ([]projectBacklog, *corev1.ConfigMap, error) {
	commands, err := d.commandStore(ctx)
	if err != nil {
		return nil, nil, err
	}
	if dispatchPaused(commands) {
		return nil, nil, hold("dispatch paused")
	}
	for _, column := range slices.Sorted(maps.Keys(routes)) {
		st := routes[column]
		err := d.stageAvailable(ctx, commands, "", st.name(), "")
		if errors.Is(err, errPodBusy) {
			return nil, nil, hold("%s stage holds an open command", st.name())
		}
		if err != nil {
			return nil, nil, err
		}
	}
	var backlogs []projectBacklog
	for _, config := range d.projects {
		scope, err := d.projectScope(config)
		if err != nil {
			return nil, nil, err
		}
		cards, err := scope.idleBacklog(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", scope.project, err)
		}
		backlogs = append(backlogs, projectBacklog{scope, cards})
	}
	return backlogs, commands, nil
}

// idleBacklog reads one board and returns its Backlog column, or an
// errHeld error naming a card that keeps the board busy.
func (d *projectDispatcher) idleBacklog(ctx context.Context) ([]card, error) {
	b, err := d.projectBoard(ctx)
	if err != nil {
		return nil, err
	}
	var backlog, inProgress []card
	for _, col := range b.Data.Columns {
		switch col.Slug {
		case backlogColumn:
			backlog = col.Tasks
		case strandedColumn:
			inProgress = col.Tasks
		default:
			if _, active := d.flow.sweep(col.Slug); active && len(col.Tasks) > 0 {
				return nil, hold("pipeline busy: %s is in %s", col.Tasks[0].name(), col.Slug)
			}
		}
	}
	// Parents stay In Progress to coordinate children. Check their identity
	// only after ruling out work visible from the other columns alone.
	read := d.readWorkflow()
	for _, c := range inProgress {
		_, isParent, err := read.parentChildren(ctx, c.ID)
		if err != nil {
			return nil, fmt.Errorf("check workflow parent %s: %w", c.name(), err)
		}
		if !isParent {
			return nil, hold("pipeline busy: %s is in %s", c.name(), strandedColumn)
		}
	}
	return backlog, nil
}

// errMoveUnresolved is an ineligible card that needs an operator: an earlier
// move of it out of Backlog was claimed and never confirmed. It would be
// chosen, and fail to move, every day.
var errMoveUnresolved = fmt.Errorf("%w: an earlier move is unresolved; recover it by hand", errWorkflowBlocked)

// bestCandidate returns the card to promote: the first eligible card of the
// highest priority that has one, oldest first within it, or an errHeld error
// when no card qualifies. Priority is on the board already. Within a
// priority, every card gets firstLook - one history read that rules out
// worked cards and dates the rest - and the remaining checks run in queue
// order (compareQueuedCards), stopping at the first card that passes. Lower
// priorities are never read when a higher one has an eligible card.
func bestCandidate(ctx context.Context, backlogs []projectBacklog, commands *corev1.ConfigMap) (queuedCard, error) {
	type onBoard struct {
		scope *projectDispatcher
		card  card
	}
	byPriority := map[int][]onBoard{}
	for _, b := range backlogs {
		for _, c := range b.cards {
			rank := priorityRank(c.Priority)
			byPriority[rank] = append(byPriority[rank], onBoard{b.scope, c})
		}
	}
	for _, rank := range slices.Sorted(maps.Keys(byPriority)) {
		var waiting []queuedCard
		for _, b := range byPriority[rank] {
			entry, err := b.scope.firstLook(ctx, b.card, commands)
			if skipIneligible(b.scope, b.card, err) {
				continue
			}
			if err != nil {
				return queuedCard{}, err
			}
			waiting = append(waiting, entry)
		}
		slices.SortFunc(waiting, compareQueuedCards)
		for _, entry := range waiting {
			next, err := entry.scope.promotionCandidate(ctx, entry)
			if skipIneligible(entry.scope, entry.card, err) {
				continue
			}
			if err != nil {
				return queuedCard{}, err
			}
			return next, nil
		}
	}
	return queuedCard{}, hold("no eligible backlog card")
}

// skipIneligible logs an ineligible card - once, at Error when it needs an
// operator - and reports it. Any other error is the caller's to return.
func skipIneligible(scope *projectDispatcher, c card, err error) bool {
	if !errors.Is(err, errWorkflowBlocked) {
		return false
	}
	level := slog.LevelInfo
	if errors.Is(err, errMoveUnresolved) {
		level = slog.LevelError
	}
	slog.Log(context.Background(), level, "promote skip", "project", scope.project, "card", c.name(), "reason", err)
	return true
}

// firstLook reads the card's history and returns its queue entry, still
// without the repository and detail promotionCandidate adds: enough to rule
// out a card that was worked before or whose last move is unresolved, and to
// date and order the rest. An ineligible card is an errWorkflowBlocked error.
//
// Only cards the flow says were never worked qualify: a card that failed back
// to Backlog was worked, and promoting it would retry a failure every day. A
// human moving it to To Do is still the way to retry. The card's own Kaneo
// history decides, so nothing the dispatcher stores or archives can change it.
// That rests on Kaneo returning a task's full history when no limit is asked
// for, as v2.48.0 does; recheck it when upgrading Kaneo.
func (d *projectDispatcher) firstLook(ctx context.Context, c card, commands *corev1.ConfigMap) (queuedCard, error) {
	work, err := d.cardHistory(ctx, c.ID)
	if err != nil {
		return queuedCard{}, fmt.Errorf("%s: %s: %w", d.project, c.name(), err)
	}
	if d.flow.workedBefore(work) {
		return queuedCard{}, blocked("it has moved past To Do before")
	}
	last, err := readMove(commands, c.ID)
	if err != nil {
		return queuedCard{}, err
	}
	if last.unresolvedFrom(backlogColumn, work.enteredAt) {
		return queuedCard{}, errMoveUnresolved
	}
	entry, err := d.queueEntry(c, backlogColumn, d.flow.routes()[authorColumn], "", work, "")
	if err != nil {
		// A card nothing dates cannot take its place in the queue; it is
		// skipped rather than stopping every other card's promotion.
		return queuedCard{}, blocked("%v", err)
	}
	return entry, nil
}

// promotionCandidate runs the remaining checks on a firstLook entry and
// completes it, or returns an errWorkflowBlocked error saying why the card is
// not eligible.
func (d *projectDispatcher) promotionCandidate(ctx context.Context, entry queuedCard) (queuedCard, error) {
	c := entry.card
	// The same gate a launch passes: manual cards, unmet dependencies and
	// workflow parents and children are not standalone work.
	if err := d.workflowGate(ctx, c.ID); err != nil {
		return queuedCard{}, err
	}
	if _, err := d.taskBackend(ctx, c.ID); err != nil {
		return queuedCard{}, err
	}
	repo, ok, err := d.repoForTask(ctx, c.ID)
	if err != nil {
		return queuedCard{}, fmt.Errorf("%s: %s: %w", d.project, c.name(), err)
	}
	if !ok {
		return queuedCard{}, blocked("card needs exactly one repo: label")
	}
	if err := d.requireRepository(repo); err != nil {
		return queuedCard{}, err
	}
	label := c.Priority
	if label == "" {
		label = "no-priority"
	}
	entry.repo = repo
	entry.detail = fmt.Sprintf("%s: %s (%s, %s): backlog -> %s", d.project, c.name(), repo, label, authorColumn)
	return entry, nil
}

// today is the UTC day promotions are counted in. Days are YYYY-MM-DD, so
// they compare in time order as strings.
func (d *dispatcher) today() string { return d.clockNow().UTC().Format(time.DateOnly) }

// clockNow is the dispatcher's clock: injected for tests, the wall clock
// otherwise.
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
		slog.Info("promoted", append(attrs, "card", p.detail)...)
	}
}
