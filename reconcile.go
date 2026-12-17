package main

// Reconciliation completes merged cards and retries stale active stages.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"time"
)

var errSweepRunning = errors.New("reconcile already running")

// sweep is what one reconcile pass found, as lines a human reads in the
// log. Returned rather than only logged, so the summary says what
// happened in one place.
type sweep struct {
	checked      int
	completed    []string
	redispatched []string
	skipped      []string
	errors       []string
}

type cardOutcome uint8

const (
	unchanged cardOutcome = iota
	completed
	redispatched
	skipped
)

type cardResult struct {
	outcome cardOutcome
	detail  string
}

// The author moves cards to in-progress before working. Retry a stale card
// there through the author, which owns the resume and rework decisions.
const strandedColumn = "in-progress"

// sweeps maps active columns to the stage responsible for resuming them.
func sweeps(column string) (string, bool) {
	if column == strandedColumn {
		return routes[authorColumn], true
	}
	st, ok := routes[column]
	return st, ok
}

// reconcile scans configured projects under one lock, then schedules globally.
// Project-local eligibility failures do not block another project's candidates;
// the shared command store and named Jobs still arbitrate every launch.
func (d *dispatcher) reconcile(ctx context.Context, dryRun bool) (sweep, error) {
	if !d.sweepMu.TryLock() {
		return sweep{}, errSweepRunning
	}
	defer d.sweepMu.Unlock()
	var out sweep
	var queue []queuedCard
	for _, config := range d.projects {
		scope, err := d.projectScope(config)
		if err != nil {
			return out, err
		}
		if err := scope.collect(ctx, dryRun, &out, &queue); err != nil {
			out.errors = append(out.errors, scope.project+": "+err.Error())
		}
	}
	slices.SortFunc(queue, compareQueuedCards)
	attemptedStages := map[string]bool{}
	for _, next := range queue {
		if attemptedStages[next.stage] {
			continue
		}
		detail := next.scope.project + ": " + next.detail
		name := next.scope.project + ": " + next.card.name()
		if dryRun {
			attemptedStages[next.stage] = true
			out.redispatched = append(out.redispatched, detail+" [dry-run]")
			continue
		}
		slog.Info("reconcile: stuck card, re-dispatching", "project", next.scope.project, "task", next.card.name(), "column", next.column, "priority", next.card.Priority)
		err := next.scope.runStage(ctx, next.repo, next.stage, next.card, next.column)
		if errors.Is(err, errCardChanged) || errors.Is(err, errWorkflowBlocked) {
			out.skipped = append(out.skipped, name+": "+err.Error())
			continue
		}
		// A launch, occupied worker or uncertain shared operation consumes this slot.
		attemptedStages[next.stage] = true
		if err != nil {
			if errors.Is(err, errStageBusy) || errors.Is(err, errWorkStarted) {
				out.skipped = append(out.skipped, name+": "+err.Error())
			} else {
				out.errors = append(out.errors, name+": "+err.Error())
			}
			continue
		}
		out.redispatched = append(out.redispatched, detail)
	}
	return out, nil
}

func (d *projectDispatcher) recoverCommands(ctx context.Context, out *sweep) error {
	cm, err := d.commandStore(ctx)
	if err != nil {
		return err
	}
	for id := range cm.Data {
		if !isCommandRecord(id) {
			continue
		}
		command, err := readCommand(cm, id)
		if err != nil {
			return err
		}
		if command == nil || command.Project != d.project {
			continue
		}
		switch {
		case command.Handoff != nil && command.Phase == dependencyPending:
			err = d.finishDependency(ctx, id, command)
		case command.Stage == "merge" && command.Phase == "reporting" && command.MergePR > 0:
			err = d.finishReportedMerge(ctx, cm, id, command)
			if err == nil {
				out.completed = append(out.completed, id+": acknowledged verified merge")
			}
		default:
			continue
		}
		if err != nil {
			detail := fmt.Sprintf("%s: command %s recovery: %s", d.reportID(id), d.reportID(command.ID), d.reportRefusal(err))
			if errors.Is(err, errWorkflowBlocked) {
				out.skipped = append(out.skipped, detail)
			} else {
				out.errors = append(out.errors, detail)
			}
		}
	}
	return nil
}

func (d *projectDispatcher) collect(ctx context.Context, dryRun bool, out *sweep, queue *[]queuedCard) error {
	if !dryRun {
		if err := d.recoverCommands(ctx, out); err != nil {
			return err
		}
	}
	b, err := d.projectBoard(ctx)
	if err != nil {
		return err
	}
	var candidates []queuedCard
	blockedStages := map[string]bool{}
	for _, col := range b.Data.Columns {
		if _, ok := d.flow.sweep(col.Slug); !ok && col.Slug != "needs-human-review" {
			continue
		}
		for _, c := range col.Tasks {
			out.checked++
			result, err := d.reconcileCard(ctx, col.Slug, c, dryRun, b, &candidates)
			if err != nil {
				detail := d.project + ": " + c.name() + ": " + err.Error()
				if errors.Is(err, errWorkflowBlocked) {
					out.skipped = append(out.skipped, detail)
				} else {
					out.errors = append(out.errors, detail)
					if st, ok := d.flow.sweep(col.Slug); ok {
						blockedStages[st] = true
					}
				}
				continue
			}
			detail := d.project + ": " + result.detail
			switch result.outcome {
			case completed:
				out.completed = append(out.completed, detail)
			case redispatched:
				out.redispatched = append(out.redispatched, detail)
			case skipped:
				out.skipped = append(out.skipped, detail)
			}
		}
	}
	for _, next := range candidates {
		if !blockedStages[next.stage] {
			*queue = append(*queue, next)
		}
	}
	return nil
}

// reconcileCard decides one card in a swept column: leave it, say why it
// was skipped, or start the work it is owed. Anything the sweep could not
// find out lands in errors, never in silence: an error here must not
// read as "nothing to do", because a card nobody can see is the failure
// this sweep exists for.
func (d *projectDispatcher) reconcileCard(ctx context.Context, column string, c card, dryRun bool, b board, queue *[]queuedCard) (cardResult, error) {
	// One planning pass per card: its labels, relations and history are read
	// once here. What a board write re-reads is stated at workflowParent;
	// a launch gates again from a new pass in runStage.
	read := d.readWorkflow()
	children, isParent, err := read.parentChildren(ctx, c.ID)
	if err != nil {
		return cardResult{}, err
	}
	if isParent {
		return read.workflowParent(ctx, c.ID, children, dryRun)
	}
	manual, err := read.manualTask(ctx, c.ID)
	if err != nil {
		return cardResult{}, err
	}
	if manual {
		return cardResult{skipped, c.name() + ": manual completion required"}, nil
	}
	st, _ := d.flow.sweep(column)

	if column == "needs-human-review" {
		st = d.flow.routes()[authorColumn]
	}

	repo, ok, err := read.repoForTask(ctx, c.ID)
	if err != nil {
		return cardResult{}, err
	}
	if !ok {
		return cardResult{skipped, c.name() + ": card needs exactly one repo: label"}, nil
	}
	if err := d.requireRepository(repo); err != nil {
		return cardResult{skipped, c.name() + ": " + err.Error()}, nil
	}
	pr, err := read.mergedWork(ctx, c.ID)
	if err != nil {
		return cardResult{}, err
	}
	if pr != nil {
		changed, err := d.completeMergedTask(ctx, c.ID, column, repo, pr.Number, b, dryRun)
		if err != nil {
			return cardResult{}, err
		}
		if !changed {
			return cardResult{skipped, c.name() + ": card changed since board snapshot"}, nil
		}
		line := fmt.Sprintf("%s: PR #%d merged; %s -> done", c.name(), pr.Number, column)
		if dryRun {
			line += " [dry-run]"
		}
		return cardResult{completed, line}, nil
	}
	if column == "needs-human-review" {
		if !dryRun {
			cm, err := d.commandStore(ctx)
			if err != nil {
				return cardResult{}, err
			}
			cmd, err := readCommand(cm, c.ID)
			if err != nil {
				return cardResult{}, err
			}
			if cmd != nil && cmd.Project == d.project && cmd.Change != nil && cmd.Change.Command == cmd.ID {
				err := d.queueChange(ctx, cmd.Change)
				if errors.Is(err, errCardChanged) {
					return cardResult{}, nil
				} // a later human hold needs its own decision
				return cardResult{}, err
			}
		}
		return cardResult{}, nil
	}

	if err := read.settledGate(ctx, c.ID); err != nil {
		return cardResult{}, err
	}
	work, err := read.taskWork(ctx, c.ID, st)
	if err == nil {
		work, err = d.commandWork(ctx, c.ID, st, work)
	}
	if err != nil {
		return cardResult{}, err
	}
	since, err := work.clock(c)
	if err != nil {
		return cardResult{}, err
	}
	delay := time.Duration(0)
	if column == strandedColumn {
		delay = d.unclaimed
	}
	if !work.startedAt.IsZero() {
		since = work.startedAt
		delay = d.stale
	}
	age := time.Since(since)
	if age < delay {
		return cardResult{}, nil
	}
	// The stage owns resume/rework policy. A PR or integration status may
	// exist even though its corresponding board transition never happened.
	line := fmt.Sprintf("%s (%s, %dh)", c.name(), column, int(age.Hours()))
	entry, err := d.queueEntry(c, column, st, repo, work, line)
	if err != nil {
		return cardResult{}, err
	}
	*queue = append(*queue, entry)
	return cardResult{}, nil
}

// Workers post this exact marker after acquiring their lock and reaching the
// task's work. Kaneo's activity timestamps survive dispatcher/pod restarts.
const workStartedPrefix = "Work started: "

type workState struct {
	enteredAt     time.Time
	previousVisit time.Time
	from, to      string // endpoints of the latest status change
	startedAt     time.Time
	// destinations is every column the card was ever moved into, from
	// Kaneo's own history: Kaneo returns a task's full feed when no limit is
	// asked for, and none is. "" stands for a move whose destination Kaneo
	// did not record. What a destination means is the flow's business; see
	// dispatchFlow.workedBefore.
	destinations []string
}

// cardHistory is the card's latest column visit and every column it was
// moved into, without any stage's start.
func (d *dispatcher) cardHistory(ctx context.Context, id string) (workState, error) {
	return d.taskWork(ctx, id, "")
}

// clock is when the card entered its current column, the FIFO key every
// queue sorts by. No recorded move means the card was created straight into
// this column and never moved, so no webhook ever fired for it: creation is
// the clock.
func (w workState) clock(c card) (time.Time, error) {
	if !w.enteredAt.IsZero() {
		return w.enteredAt, nil
	}
	if c.CreatedAt == "" {
		return time.Time{}, fmt.Errorf("no recorded move and no createdAt, so nothing dates it")
	}
	at, err := time.Parse(time.RFC3339Nano, c.CreatedAt)
	if err != nil {
		return time.Time{}, fmt.Errorf("createdAt %q: %w", c.CreatedAt, err)
	}
	return at, nil
}

// activityEntry is one entry of a card's Kaneo activity feed, as the column
// visit and stage start reads see it.
type activityEntry struct {
	Type      string `json:"type"`
	CreatedAt string `json:"createdAt"`
	Content   string `json:"content"`
	EventData *struct {
		NewStatus string `json:"newStatus"`
		OldStatus string `json:"oldStatus"`
	} `json:"eventData"`
}

// taskActivity is the one read behind taskWork and cardHistory. A pass caches
// this read; see workflowRead.
func (d *dispatcher) taskActivity(ctx context.Context, id string) ([]activityEntry, error) {
	var acts []activityEntry
	err := d.kaneo(ctx, "/activity/"+url.PathEscape(id), &acts)
	return acts, err
}

// taskWork reads a card's latest column visit and, for a stage, the latest
// start of that stage within the visit. cardHistory is the stage-free read.
func (d *dispatcher) taskWork(ctx context.Context, id string, st string) (workState, error) {
	acts, err := d.taskActivity(ctx, id)
	if err != nil {
		return workState{}, err
	}
	return workFromActivity(id, acts, st)
}

// workFromActivity folds a card's feed into its latest column visit and the
// latest start of st within that visit.
func workFromActivity(id string, acts []activityEntry, st string) (workState, error) {
	var work workState
	marker := workStartedPrefix + "stage-" + st
	for _, a := range acts {
		moved := a.Type == "status_changed"
		started := st != "" && a.Type == "comment" && a.Content == marker
		if !moved && !started {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, a.CreatedAt)
		if err != nil {
			return workState{}, fmt.Errorf("activity of %s: createdAt %q: %w", id, a.CreatedAt, err)
		}
		if moved && at.After(work.enteredAt) {
			work.previousVisit = work.enteredAt
			work.enteredAt = at
			work.from, work.to = "", ""
			if a.EventData != nil {
				work.from, work.to = a.EventData.OldStatus, a.EventData.NewStatus
			}
		} else if moved && at.Equal(work.enteredAt) {
			// Equal timestamps do not identify a unique last move.
			work.from, work.to = "", ""
		} else if moved && at.Before(work.enteredAt) && at.After(work.previousVisit) {
			work.previousVisit = at
		}
		if moved {
			destination := ""
			if a.EventData != nil {
				destination = a.EventData.NewStatus
			}
			work.destinations = append(work.destinations, destination)
		}
		if started && at.After(work.startedAt) {
			work.startedAt = at
		}
	}
	// A later column move starts a new attempt, even when it returns to the
	// same stage. A prior attempt must never delay picking up the new one.
	if work.startedAt.Before(work.enteredAt) {
		work.startedAt = time.Time{}
	}
	return work, nil
}

// github reads the REST API with the configured token.
func (d *dispatcher) github(ctx context.Context, p string, out any) error {
	return getJSON(ctx, d.client, d.githubURL+p, d.ghToken, out)
}

// runSweep is reconcile plus its log lines, for the handler that runs it
// after answering.
func (d *dispatcher) runSweep(ctx context.Context, dryRun bool) {
	s, err := d.reconcile(ctx, dryRun)
	if errors.Is(err, errSweepRunning) {
		slog.Info("reconcile already running")
		return
	}
	if err != nil {
		slog.Error("reconcile failed", "err", err)
		return
	}
	slog.Info("reconcile done", "checked", s.checked,
		"completed", len(s.completed), "redispatched", len(s.redispatched), "skipped", len(s.skipped), "errors", len(s.errors))
	for _, line := range s.completed {
		slog.Info("reconcile complete", "card", line)
	}
	for _, line := range s.redispatched {
		slog.Info("reconcile redispatch", "card", line)
	}
	for _, line := range s.skipped {
		slog.Info("reconcile skip", "card", line)
	}
	for _, line := range s.errors {
		slog.Error("reconcile error", "card", line)
	}
}

// Only the newest PR from this repository and exact task branch can finish
// a card. Paginate so an old merge cannot hide a newer use of the branch.
type pullRequest struct {
	State    string  `json:"state"`
	Body     string  `json:"body"`
	Number   int     `json:"number"`
	MergedAt *string `json:"merged_at"`
	Base     struct {
		Ref  string `json:"ref"`
		Repo struct {
			FullName string `json:"full_name"`
		} `json:"repo"`
	} `json:"base"`
	Head struct {
		SHA  string `json:"sha"`
		Ref  string `json:"ref"`
		Repo struct {
			FullName string `json:"full_name"`
		} `json:"repo"`
	} `json:"head"`
}

func (d *dispatcher) taskPullRequest(ctx context.Context, repo, id string) (*pullRequest, error) {
	branch, err := d.taskBranch(ctx, id)
	if err != nil {
		return nil, err
	}
	return d.pullRequestOn(ctx, repo, branch)
}

// pullRequestOn is the newest PR from branch in repo, in any state, or nil.
func (d *dispatcher) pullRequestOn(ctx context.Context, repo, branch string) (*pullRequest, error) {
	owner, _, _ := strings.Cut(repo, "/")
	var newest *pullRequest
	for page := 1; ; page++ {
		q := url.Values{"head": {owner + ":" + branch}, "state": {"all"}, "per_page": {"100"}, "page": {fmt.Sprint(page)}, "sort": {"created"}, "direction": {"desc"}}
		var prs []pullRequest
		if err := d.github(ctx, "/repos/"+repo+"/pulls?"+q.Encode(), &prs); err != nil {
			return nil, err
		}
		for _, pr := range prs {
			if pr.Head.Ref == branch && strings.EqualFold(pr.Head.Repo.FullName, repo) && (newest == nil || pr.Number > newest.Number) {
				copy := pr
				newest = &copy
			}
		}
		if len(prs) < 100 {
			return newest, nil
		}
	}
}

// Kaneo requires a full task PUT. Re-read first, preserve its fields, strip
// nulls as required by the API, and verify the result. There is no conditional
// update support, so a concurrent edit between GET and PUT remains possible.
func (d *projectDispatcher) completeMergedTask(ctx context.Context, id, column, repo string, prNumber int, b board, dry bool) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	done := 0
	for _, col := range b.Data.Columns {
		if col.Slug == "done" {
			done++
		}
	}
	if done != 1 {
		return false, fmt.Errorf("project must have exactly one Done column")
	}
	work, err := d.cardHistory(ctx, id)
	if err != nil {
		return false, err
	}
	// Planning established that this PR merged. Recheck the board facts
	// that tie it to this card before claiming the completion.
	check := d.readWorkflow()
	_, parent, err := check.parentChildren(ctx, id)
	if err != nil || parent {
		return false, err
	}
	manual, err := check.manualTask(ctx, id)
	if err != nil || manual {
		return false, err
	}
	sameRepo, err := check.taskInRepository(ctx, id, repo)
	if err != nil || !sameRepo {
		return false, err
	}
	if err := check.requireYieldedDependency(ctx, id); err != nil {
		return false, err
	}
	currentPR, err := check.mergedWork(ctx, id)
	if err != nil || currentPR == nil || currentPR.Number != prNumber {
		return false, err
	}
	verified, err := d.mergeVerified(ctx, id, prNumber)
	if err != nil {
		return false, err
	}
	if !verified {
		return false, blocked("commanded merge is awaiting verification or recovery")
	}
	move, err := d.prepareMove(ctx, id, column, "merge-observed", work.enteredAt)
	if err != nil {
		return false, err
	}
	if !check.fresh() {
		return false, errKaneoObservationChanged
	}
	return d.applyMove(ctx, move, dry)
}
