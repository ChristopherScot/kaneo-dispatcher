package main

// Daily promotion: when nothing is working and the work account has quota
// to spare, move the most important untouched backlog card to To Do.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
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
// one card promoted is the best across all of them. Cheap checks run before
// the pods are woken. An error is something the pass could not find out; it
// never promotes on a guess.
func (d *dispatcher) promote(ctx context.Context, dryRun bool) (promotion, error) {
	if !d.promoteMu.TryLock() {
		return promotion{}, errPromotionRunning
	}
	defer d.promoteMu.Unlock()
	today := time.Now().UTC().Format(time.DateOnly)

	idle, err := d.idleBoards(ctx)
	if err != nil || idle.held != "" {
		return promotion{held: idle.held}, err
	}
	if day, err := lastPromotion(idle.store); err != nil || day == today {
		return promotion{held: "already promoted today"}, err
	}

	var queue []queuedCard
	for _, b := range idle.backlogs {
		for _, c := range b.cards {
			next, err := b.scope.promotionCandidate(ctx, c, idle.store)
			if errors.Is(err, errWorkflowBlocked) {
				slog.Info("promote skip", "project", b.scope.project, "card", c.name(), "reason", err)
				continue
			}
			if err != nil {
				return promotion{}, fmt.Errorf("%s: %s: %w", b.scope.project, c.name(), err)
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

	// Waking and probing take minutes. Read the boards and stages again so
	// the move acts on a fresh "nothing is working", not the one from before.
	// Kaneo has no conditional writes, so a drag in the milliseconds left
	// can still land beside the promoted card; the queue runs both in turn.
	idle, err = d.idleBoards(ctx)
	if err != nil || idle.held != "" {
		return promotion{usage: &usage, held: idle.held}, err
	}
	if dryRun {
		return promotion{usage: &usage, promoted: next.detail + " [dry-run]"}, nil
	}
	if err := d.claimPromotion(ctx, idle.store, today); err != nil {
		if errors.Is(err, errAlreadyPromoted) {
			return promotion{usage: &usage, held: "already promoted today"}, nil
		}
		return promotion{usage: &usage}, err
	}
	moved, err := next.scope.moveTicket(ctx, next.card.ID, backlogColumn, "backlog-promoted", *next.card.queueVisit, false)
	if err != nil {
		return promotion{usage: &usage}, err
	}
	if !moved {
		return promotion{usage: &usage, held: next.detail + " changed before it could be moved"}, nil
	}
	return promotion{usage: &usage, promoted: next.detail}, nil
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
	for _, st := range routes {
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

var errAlreadyPromoted = errors.New("already promoted today")

// lastPromotion is the UTC day of the last claimed promotion, or "".
func lastPromotion(cm *corev1.ConfigMap) (string, error) {
	raw := cm.Data[promotionKey]
	if raw == "" {
		return "", nil
	}
	var day string
	if err := json.Unmarshal([]byte(raw), &day); err != nil {
		return "", fmt.Errorf("%s: %w", promotionKey, err)
	}
	return day, nil
}

// claimPromotion records today's promotion before the move, through the
// command store's compare-and-set, so a second trigger the same day - a
// manual Job, a rollout's second replica - finds the claim and holds. A
// claim whose move then fails still counts: tomorrow is the retry.
func (d *dispatcher) claimPromotion(ctx context.Context, cm *corev1.ConfigMap, day string) error {
	if last, err := lastPromotion(cm); err != nil || last == day {
		if err == nil {
			err = errAlreadyPromoted
		}
		return err
	}
	err := d.saveCommandRecord(ctx, cm, promotionKey, day)
	if !errors.Is(err, errWorkflowBlocked) {
		return err
	}
	// A blocked save is either a racing claim or a full store. Only the
	// first is "already promoted"; the second must surface.
	fresh, readErr := d.commandStore(ctx)
	if readErr != nil {
		return errors.Join(err, readErr)
	}
	if last, _ := lastPromotion(fresh); last == day {
		return errAlreadyPromoted
	}
	return err
}

// promotionCandidate returns the card's queue entry, or an
// errWorkflowBlocked error saying why it is not eligible. Only cards
// automation has never touched qualify: author-failed returns cards to
// Backlog, and promoting those would retry a failure every day. A human
// moving a card to To Do is still the way to retry.
func (d *projectDispatcher) promotionCandidate(ctx context.Context, c card, store *corev1.ConfigMap) (queuedCard, error) {
	if automationTouched(store, c.ID) {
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
	priority, err := priorityRank(c.Priority)
	if err != nil {
		return queuedCard{}, err
	}
	work, err := d.taskWork(ctx, c.ID, stage{})
	if err != nil {
		return queuedCard{}, err
	}
	entered, err := work.clock(c)
	if err != nil {
		return queuedCard{}, err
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
