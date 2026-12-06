package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/ChristopherScot/kaneo-dispatcher/internal/protocol"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

type dependencyCycle struct{ path []string }

func (c *dependencyCycle) Error() string { return "dependency cycle: " + strings.Join(c.path, " -> ") }
func (*dependencyCycle) Unwrap() error   { return errWorkflowBlocked }

type parkedChild struct {
	Dependency string    `json:"dependency"`
	Visit      time.Time `json:"visit"`
}

type dependencyHandoff struct {
	ProposalTitle string              `json:"proposalTitle,omitempty"`
	CreateClaim   time.Time           `json:"createClaim,omitzero"`
	ParkedVisit   time.Time           `json:"parkedVisit,omitzero"`
	Request       protocol.Dependency `json:"request"`
	Parent        string              `json:"parent,omitempty"`
	Hold          string              `json:"hold,omitempty"`
}

func (h dependencyHandoff) edge(id string) taskRelation {
	return taskRelation{Source: h.Request.Task, Target: id, Type: "blocks"}
}

// Pending proposals participate in cycle detection before their board edges
// exist. Claim against the entire snapshot: concurrent opposite proposals
// cannot both pass validation using the same graph.
func (d *projectDispatcher) acceptDependency(ctx context.Context, cm *corev1.ConfigMap, command *workerCommand, report workerReport) error {
	if report.Dependency == nil || !report.Dependency.Valid() || command.MergePR != 0 {
		return blocked("invalid dependency report or merge already authorized")
	}
	if _, err := fsmEvent(ctx, d.flow.ticketFSM(command.Column), report.Event); err != nil {
		return err
	}
	var payload promptPayload
	if command.Prompt == nil || json.Unmarshal([]byte(command.Prompt.Payload), &payload) != nil || payload.DependencyInstructions == "" {
		return blocked("command does not support dependency reports")
	}
	phase, err := fsmEvent(ctx, newCommandFSM(command.Phase), "yield")
	if err != nil {
		return err
	}
	parent, err := d.workflowMembership(ctx, report.Task)
	if err != nil {
		return err
	}
	h := &dependencyHandoff{Request: *report.Dependency, Parent: parent}
	read := d.readWorkflow()
	if err := read.includeHandoffs(cm, report.Task); err != nil {
		return err
	}
	// Validate the same plan and manual gates as the running command while
	// ignoring its newly discovered edge, which may already exist on the board.
	eligibility := d.readWorkflow()
	links, err := eligibility.relations(ctx, report.Task)
	if err != nil {
		return err
	}
	eligibility.links[report.Task] = slices.DeleteFunc(slices.Clone(links), func(r taskRelation) bool { return r == h.edge(report.Task) })
	if err := eligibility.gate(ctx, report.Task); err != nil {
		return err
	}
	if report.Dependency.Task == proposalTask {
		title, _, ok := proposalText(report.Dependency.Reason)
		if !ok || command.FlowVersion < 2 || !payload.AllowProposal || command.Change != nil {
			return blocked("invalid or unsupported prerequisite proposal")
		}
		h.ProposalTitle = title
	} else {
		links, err = read.relations(ctx, report.Task)
		if err != nil {
			return err
		}
		read.links[report.Task] = append(links, h.edge(report.Task))
		_, h.Hold, err = read.classifyDependencies(ctx, report.Task, h.Request.Task, true)
		if err != nil {
			return err
		}
	}
	if !read.fresh() || !eligibility.fresh() {
		return errKaneoObservationChanged
	}
	command.Handoff, command.Phase = h, phase
	// Free the frozen prompt before storing the bounded report.
	command.Prompt.Payload = ""
	return saveState(ctx, d.stateMaps, cm, report.Task, command)
}

func (r *workflowRead) classifyDependencies(ctx context.Context, id, target string, rejectDone bool) (deps []string, hold string, err error) {
	direct, err := r.dependencyTarget(ctx, target)
	if err != nil {
		return nil, "", err
	}
	if direct.ID == "" {
		return nil, "The reported prerequisite is missing or belongs to another project.", nil
	}
	if rejectDone && direct.Status == "done" {
		return nil, "The reported prerequisite is already in Done. Verify its merge and the remaining requirement.", nil
	}
	deps, err = r.prerequisites(ctx, id)
	var cycle *dependencyCycle
	if errors.As(err, &cycle) {
		hold, err = r.describeCycle(ctx, cycle)
		return nil, hold, err
	}
	if err != nil {
		return nil, "", err
	}
	for _, dep := range deps {
		task, err := r.dependencyTarget(ctx, dep)
		if err != nil {
			return nil, "", err
		}
		if task.ID == "" {
			return nil, "A prerequisite is missing or belongs to another project: " + dep, nil
		}
		_, parent, err := r.parentChildren(ctx, dep)
		if err != nil {
			return nil, "", err
		}
		if parent {
			return nil, "A prerequisite is a workflow parent (" + dep + "). Its children must finish before it can close.", nil
		}
	}
	return deps, "", nil
}

// Include accepted obligations whose board edge may still be pending or
// may have been manually removed. The reporting task gets its proposed edge
// separately so replay can also validate the prior plan without it.
func (r *workflowRead) includeHandoffs(cm *corev1.ConfigMap, except string) error {
	for id := range cm.Data {
		if !isCommandRecord(id) || id == except {
			continue
		}
		cmd, err := readCommand(cm, id)
		if err != nil {
			return err
		}
		if cmd == nil || cmd.Project != r.project || cmd.Handoff == nil || cmd.Handoff.Hold != "" || cmd.Handoff.Request.Task == proposalTask || (cmd.Phase != dependencyPending && cmd.Outcome != cmd.Stage+"-dependency") {
			continue
		}
		if r.obligations == nil {
			r.obligations = make(map[string]taskRelation)
		}
		r.obligations[id] = cmd.Handoff.edge(id)
	}
	return nil
}

func (d *projectDispatcher) dependencyTarget(ctx context.Context, id string) (workflowTask, error) {
	var t workflowTask
	err := d.kaneo(ctx, "/task/"+id, &t)
	var status *httpStatusError
	if errors.As(err, &status) && status.Code == http.StatusNotFound {
		return workflowTask{}, nil
	}
	if err != nil {
		return workflowTask{}, err
	}
	if t.Project != d.project {
		return workflowTask{}, nil
	}
	if t.ID != id || t.Status == "" {
		return workflowTask{}, fmt.Errorf("invalid dependency task response")
	}
	return t, nil
}
func (r *workflowRead) describeCycle(ctx context.Context, cycle *dependencyCycle) (string, error) {
	var labels []string
	for _, id := range cycle.path {
		task, err := r.workflowTask(ctx, id)
		if err != nil {
			return "", err
		}
		name := id
		if task.Number > 0 {
			name = fmt.Sprintf("#%d", task.Number)
		}
		labels = append(labels, name)
	}
	return "Dependency cycle (each ticket requires the next): " + strings.Join(labels, " → "), nil
}

// A successful worker response acknowledges the durable report. Reconciliation
// finishes it only after the reporting stage's lock has been released.
func (d *projectDispatcher) recoverDependencies(ctx context.Context, out *sweep) error {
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
		if command == nil || command.Handoff == nil || command.Phase != dependencyPending || command.Project != d.project {
			continue
		}
		if err := d.finishDependency(ctx, id, command); err != nil {
			detail := fmt.Sprintf("%s: dependency handoff: %v", id, err)
			if errors.Is(err, errWorkflowBlocked) {
				out.skipped = append(out.skipped, detail)
			} else {
				out.errors = append(out.errors, detail)
			}
		}
	}
	return nil
}

func (d *projectDispatcher) finishDependency(ctx context.Context, id string, command *workerCommand) error {
	if err := d.checkCommandScope(id, command); err != nil {
		return err
	}
	st, ok := d.flow.sweep(command.Column)
	if !ok || st.name() != command.Stage {
		return blocked("handoff command stage changed")
	}
	// The reporting worker must be gone before its card moves: a session
	// worker releases its lock, a Job worker's Job is settled. A record an
	// older dispatcher rewrote has no backend and is probed like a session
	// one; the Job check is cheap enough to run for every command.
	if command.Backend != jobBackend {
		busy, err := d.podIsBusy(ctx, st.pod())
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if busy {
			return blocked("waiting for the %s worker to release its lock", command.Stage)
		}
	}
	if err := d.settleJob(ctx, command); errors.Is(err, errWorkStarted) {
		return blocked("waiting for the reporting worker Job to finish: %v", err)
	} else if err != nil {
		return err
	}
	h := command.Handoff
	event := command.Stage + "-dependency"
	if h.Hold != "" {
		event = command.Stage + "-blocked"
	}
	from, visit := command.Column, command.Visit
	if !h.ParkedVisit.IsZero() {
		from, visit, event = authorColumn, h.ParkedVisit, "dependency-invalid"
	}
	target, err := fsmEvent(ctx, d.flow.ticketFSM(from), event)
	if err != nil {
		return err
	}
	task, err := d.workflowTask(ctx, id)
	if err != nil {
		return err
	}
	work, err := d.cardHistory(ctx, id)
	if err != nil {
		return err
	}
	cm, err := d.commandStore(ctx)
	if err != nil {
		return err
	}
	current, err := readCommand(cm, id)
	if err != nil {
		return err
	}
	if current == nil || current.ID != command.ID || current.Phase != dependencyPending || current.Handoff == nil || *current.Handoff != *h {
		return errCardChanged
	}
	move, err := readMove(cm, id)
	if err != nil {
		return err
	}
	arrived := task.Status == target && move.Task == id && move.To == target && move.unresolvedFrom(from, visit) && work.enteredAt.After(visit) && work.previousVisit.Equal(visit)
	if !arrived && (task.Status != from || !work.enteredAt.Equal(visit)) {
		// A later manual move supersedes the receipt and must never be overwritten.
		if work.enteredAt.After(visit) {
			if err := d.settleSupersededProposal(ctx, id, current); err != nil {
				return err
			}
			return d.closeDependency(ctx, cm, id, current, task.Status, work.enteredAt, "dependency-superseded")
		}
		return errCardChanged
	}
	manual, err := d.manualTask(ctx, id)
	if err != nil {
		return err
	}
	if manual {
		return blocked("yielding task is manual")
	}
	if repo, ok, err := d.repoForTask(ctx, id); err != nil {
		return err
	} else if !ok || repo != command.Repo {
		return blocked("yielding task repository changed")
	}

	if h.ProposalTitle != "" && h.Request.Task == proposalTask && h.Hold == "" {
		return d.resolveProposal(ctx, cm, id, current)
	}
	if h.ProposalTitle != "" && h.Hold == "" {
		ok, err := d.taskInRepository(ctx, h.Request.Task, command.Repo)
		if err != nil {
			return err
		}
		if !ok {
			current.Handoff.Hold = "The proposed prerequisite changed repository. Verify the ticket before resuming."
			if arrived {
				current.Handoff.ParkedVisit = work.enteredAt
			}
			return d.saveCommandRecord(ctx, cm, id, current)
		}
	}
	read := d.readWorkflow()
	read.applyingHandoff = id
	var plan *workflow
	var planMap *corev1.ConfigMap
	if h.Hold == "" {
		// Validate the unmodified frozen plan with just this one proposed edge
		// hidden. This also handles a restart after Kaneo accepted the edge.
		links, err := read.relations(ctx, id)
		if err != nil {
			return err
		}
		edge := h.edge(id)
		read.links[id] = slices.DeleteFunc(slices.Clone(links), func(r taskRelation) bool { return r == edge })
		if h.Parent != "" {
			planMap, plan, err = loadWorkflow(ctx, d.stateMaps, h.Parent)
			if err != nil {
				return err
			}
			if plan == nil {
				return errCardChanged
			}
		}
		installed := plan != nil && plan.Parked[id].Dependency == h.Request.Task && arrived && plan.Parked[id].Visit.Equal(work.enteredAt)
		if !installed {
			read.links[id] = append(slices.Clone(read.links[id]), edge)
			if err := read.includeHandoffs(cm, id); err != nil {
				return err
			}
			deps, hold, err := read.classifyDependencies(ctx, id, h.Request.Task, false)
			if err != nil {
				return err
			}
			if hold != "" {
				current.Handoff.Hold = hold
				if arrived {
					current.Handoff.ParkedVisit = work.enteredAt
				}
				return d.saveCommandRecord(ctx, cm, id, current)
			}
			read.links[id] = slices.DeleteFunc(read.links[id], func(r taskRelation) bool { return r == edge })
			if err := read.gate(ctx, id); err != nil {
				return err
			}
			read.links[id] = append(read.links[id], edge)

			if plan != nil {
				if err := read.reorderForDependency(ctx, h.Parent, id, plan, deps); err != nil {
					return err
				}
			}
			if !read.fresh() {
				return errKaneoObservationChanged
			}
			if !slices.Contains(links, edge) {
				if err := d.kaneoRequest(ctx, http.MethodPost, "/task-relation", edge, nil); err != nil {
					return err
				}
			}
		} else {
			plan = nil
		}
	}
	if !arrived {
		msg := "Waiting for prerequisite " + h.Request.Task + ". " + h.Request.Reason
		if h.Hold != "" {
			msg = h.Hold + " Reported prerequisite: " + h.Request.Reason
		}
		if err := d.handoffNote(ctx, id, command.ID, msg); err != nil {
			return err
		}
		if _, err := d.moveTicket(ctx, id, from, event, visit, false); err != nil {
			return err
		}
		// Reobserve the exact arrival, including the new visit timestamp, before
		// changing the selected sibling or completing the reporting phase.
		return d.finishDependency(ctx, id, command)
	}
	if plan != nil {
		if plan.Parked == nil {
			plan.Parked = map[string]parkedChild{}
		}
		plan.Parked[id] = parkedChild{Dependency: h.Request.Task, Visit: work.enteredAt}
		if err := saveState(ctx, d.stateMaps, planMap, h.Parent, plan); err != nil {
			return err
		}
	}
	if h.Hold == "" && command.FlowVersion >= 2 {
		if err := d.queuePrerequisite(ctx, h.Request.Task, command.Repo); err != nil {
			return err
		}
	}
	return d.closeDependency(ctx, cm, id, current, target, work.enteredAt, event)
}

func (d *projectDispatcher) closeDependency(ctx context.Context, cm *corev1.ConfigMap, id string, current *workerCommand, column string, visit time.Time, outcome string) error {
	current.Column, current.Visit, current.Outcome = column, visit, outcome
	var err error
	current.Phase, err = fsmEvent(ctx, newCommandFSM(current.Phase), "yield-applied")
	if err != nil {
		return err
	}
	return d.saveCommandRecord(ctx, cm, id, current)
}

func (r *workflowRead) reorderForDependency(ctx context.Context, parent, id string, state *workflow, deps []string) error {
	if state.Index >= len(state.Order) || state.Order[state.Index] != id {
		return errCardChanged
	}
	if state.Pending != nil && (state.Pending.Task != id || state.Pending.To != authorColumn) {
		return blocked("workflow move is still pending")
	}
	links, err := r.relations(ctx, parent)
	if err != nil {
		return err
	}
	canonical, err := r.workflowOrder(ctx, parent, relationChildren(links, parent))
	if err != nil {
		return err
	}
	// Only pull unfinished prerequisites forward. All other siblings retain
	// their relative order, including the selected child immediately after X.
	remaining := state.Order[state.Index:]
	order := slices.Clone(state.Order[:state.Index])
	for _, child := range canonical {
		if slices.Contains(remaining, child) && slices.Contains(deps, child) {
			order = append(order, child)
		}
	}
	for _, child := range remaining {
		if !slices.Contains(deps, child) {
			order = append(order, child)
		}
	}
	if order[state.Index] != id {
		next := order[state.Index]
		work, err := r.cardHistory(ctx, next)
		if err != nil {
			return err
		}
		state.BacklogSince = work.enteredAt
		state.Phase, err = state.Phase.transition(ctx, "child-yielded")
		if err != nil {
			return err
		}
	}
	state.Order, state.Canonical, state.Pending = order, canonical, nil
	return nil
}

func (d *projectDispatcher) handoffNote(ctx context.Context, id, command, msg string) error {
	msg = fmt.Sprintf("Dependency report (%s). %s", command, msg)
	var history []promptComment
	if err := d.kaneo(ctx, "/activity/"+id, &history); err != nil {
		return err
	}
	for _, a := range history {
		if a.Type == "comment" && a.Content == msg {
			return nil
		}
	}
	return d.workerArtifact(ctx, workerReport{Task: id, Event: "note", Message: msg})
}

// The receipt protects a parked task even if someone removes its board edge.
// Check the prerequisite's live merge evidence directly. Its own receipt is
// checked before it can advance, without a recursive walk of command records.
func (r *workflowRead) requireYieldedDependency(ctx context.Context, id string) error {
	cm, err := r.commandStore(ctx)
	if err != nil {
		return err
	}
	cmd, err := readCommand(cm, id)
	if err != nil {
		return err
	}
	if cmd != nil && cmd.Phase == dependencyPending && r.applyingHandoff != id {
		return blocked("dependency handoff is pending")
	}
	if cmd == nil || cmd.Handoff == nil || cmd.Phase != "finished" || cmd.Outcome != cmd.Stage+"-dependency" {
		return nil
	}
	x := cmd.Handoff.Request.Task
	if cmd.Handoff.ProposalTitle != "" {
		ok, err := r.taskInRepository(ctx, x, cmd.Repo)
		if err != nil {
			return err
		}
		if !ok {
			return blocked("prerequisite %s changed repository", x)
		}
	}
	task, err := r.workflowTask(ctx, x)
	if err != nil {
		return err
	}
	if task.Status == "done" {
		pr, err := r.mergedWork(ctx, x)
		if err != nil {
			return err
		}
		if pr != nil {
			ok, err := r.mergeVerified(ctx, x, pr.Number)
			if err != nil {
				return err
			}
			if ok {
				return nil
			}
		}
	}
	return blocked("waiting for reported dependency %s to be Done and merged", x)
}
