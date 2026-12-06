package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ChristopherScot/kaneo-dispatcher/internal/protocol"
	corev1 "k8s.io/api/core/v1"
)

// Reserved in dependency files. Kaneo generates alphanumeric task IDs.
const proposalTask = "__propose__"

func normalizedTitle(title string) string { return strings.Join(strings.Fields(title), " ") }

func proposalText(reason string) (title, body string, valid bool) {
	title, body, found := strings.Cut(reason, "\n")
	title, body = normalizedTitle(title), strings.TrimSpace(body)
	return title, body, found && title != "" && utf8.RuneCountInString(title) <= 160 && body != ""
}

func (h dependencyHandoff) matches(dep protocol.Dependency) bool {
	if h.ProposalTitle != "" {
		return dep.Task == proposalTask && dep.Reason == h.Request.Reason
	}
	return dep == h.Request
}

type proposalMatch struct {
	workspace  string
	task       string
	unlabelled string
	hold       string
}

// Read every task page before concluding that a ticket is missing. The board
// paginates labels separately, so fetch authoritative labels only for candidates.
func (d *projectDispatcher) findProposal(ctx context.Context, source string, cmd *workerCommand) (proposalMatch, error) {
	var match proposalMatch
	b, err := d.projectBoard(ctx)
	if err != nil {
		return match, err
	}
	if b.Data.ID != d.project || b.Data.WorkspaceID == "" || b.Pagination == nil {
		return match, fmt.Errorf("invalid project identity or pagination for prerequisite lookup")
	}
	match.workspace = b.Data.WorkspaceID
	for _, column := range b.Data.Columns {
		for _, task := range column.Tasks {
			owned := !cmd.Handoff.CreateClaim.IsZero() && strings.HasSuffix(task.Description, proposalMarker(cmd.ID))
			if !owned && (task.Status == "done" || !strings.EqualFold(normalizedTitle(task.Title), cmd.Handoff.ProposalTitle)) {
				continue
			}
			if task.Project != d.project || task.ID == "" || task.Status == "" {
				return match, fmt.Errorf("invalid proposal candidate")
			}
			repos, err := d.taskRepositories(ctx, task.ID)
			if err != nil {
				return match, err
			}
			missingLabel := owned && len(repos) == 0 && task.Status == "backlog"
			if !missingLabel && !(len(repos) == 1 && strings.EqualFold(repos[0], cmd.Repo)) {
				if owned {
					match.hold = "The ticket created for this prerequisite changed repository or column. Inspect it before resuming."
				}
				continue
			}
			if task.ID == source || task.Status == "done" || match.task != "" && match.task != task.ID {
				match.hold = "The proposed prerequisite matches the reporting ticket, a completed creation, or multiple open tickets. Identify the intended prerequisite by its Kaneo ID."
			}
			match.task = task.ID
			if missingLabel {
				match.unlabelled = task.ID
			}
		}
	}
	return match, nil
}

func proposalMarker(command string) string { return "\n\nKaneo prerequisite request: " + command }

func (d *projectDispatcher) resolveProposal(ctx context.Context, cm *corev1.ConfigMap, source string, cmd *workerCommand) error {
	h := cmd.Handoff
	read := d.readWorkflow()
	read.applyingHandoff = source
	if err := read.gate(ctx, source); err != nil {
		return err
	}
	// A competing reporter must wait until the creator has attached its repo
	// label and recorded the ID. Both writers claim against the whole snapshot.
	for id := range cm.Data {
		if id == source || !isCommandRecord(id) {
			continue
		}
		other, err := readCommand(cm, id)
		if err != nil {
			return err
		}
		if other.ownsProposalClaim(cmd) {
			return blocked("waiting for prerequisite creation by %s", id)
		}
	}
	match, err := d.findProposal(ctx, source, cmd)
	if err != nil {
		return err
	}
	if !read.fresh() {
		return errKaneoObservationChanged
	}
	switch {
	case match.hold != "":
		h.Hold = match.hold
	case match.task != "":
		if err := d.labelCreation(ctx, match, cmd); err != nil {
			return err
		}
		h.Request.Task = match.task
	case h.CreateClaim.IsZero():
		return d.createPrerequisite(ctx, cm, source, cmd)
	case time.Since(h.CreateClaim) < 2*time.Minute:
		return blocked("waiting for confirmation of prerequisite creation")
	default:
		h.Hold = "Kaneo did not confirm creation of the proposed prerequisite. Check the backlog for the requested ticket before retrying."
	}
	if err := d.saveCommandRecord(ctx, cm, source, cmd); err != nil {
		return err
	}
	return d.finishDependency(ctx, source, cmd)
}

func (owner *workerCommand) ownsProposalClaim(request *workerCommand) bool {
	if owner == nil || owner.Handoff == nil || owner.Phase != dependencyPending || owner.Handoff.Request.Task != proposalTask || owner.Handoff.CreateClaim.IsZero() {
		return false
	}
	return owner.Project == request.Project && strings.EqualFold(owner.Repo, request.Repo) && strings.EqualFold(owner.Handoff.ProposalTitle, request.Handoff.ProposalTitle)
}

func (d *projectDispatcher) createPrerequisite(ctx context.Context, cm *corev1.ConfigMap, source string, cmd *workerCommand) error {
	h := cmd.Handoff
	h.CreateClaim = time.Now().UTC()
	if err := saveState(ctx, d.stateMaps, cm, source, cmd); err != nil {
		return err
	}
	_, body, _ := proposalText(h.Request.Reason)
	task := map[string]string{"title": h.ProposalTitle, "description": body + proposalMarker(cmd.ID), "status": "backlog", "priority": "medium"}
	var created workflowTask
	err := d.kaneoRequest(ctx, http.MethodPost, "/task/"+url.PathEscape(d.project), task, &created)
	if err != nil {
		var deferred *kaneoDeferredError
		var status *httpStatusError
		if errors.As(err, &deferred) || errors.As(err, &status) && status.Code == http.StatusTooManyRequests {
			h.CreateClaim = time.Time{}
			return errors.Join(err, d.saveCommandRecord(ctx, cm, source, cmd))
		}
		return err
	}
	if created.ID == "" || created.Project != d.project || created.Status != "backlog" {
		return fmt.Errorf("invalid created prerequisite")
	}
	return d.finishDependency(ctx, source, cmd)
}

// A superseding manual move cancels scheduling. Finish labelling any card
// whose creation we already claimed so it can be found by later proposals.
func (d *projectDispatcher) settleSupersededProposal(ctx context.Context, source string, cmd *workerCommand) error {
	h := cmd.Handoff
	if h.Request.Task != proposalTask || h.CreateClaim.IsZero() {
		return nil
	}
	match, err := d.findProposal(ctx, source, cmd)
	if err != nil {
		return err
	}
	if match.unlabelled == "" && match.task == "" && time.Since(h.CreateClaim) < 2*time.Minute {
		return blocked("waiting for confirmation of superseded prerequisite creation")
	}
	return d.labelCreation(ctx, match, cmd)
}

func (d *projectDispatcher) labelCreation(ctx context.Context, match proposalMatch, cmd *workerCommand) error {
	if match.unlabelled == "" {
		return nil
	}
	label := map[string]string{"name": "repo:" + strings.TrimPrefix(cmd.Repo, d.owner+"/"), "color": "blue", "workspaceId": match.workspace, "taskId": match.unlabelled}
	return d.kaneoRequest(ctx, http.MethodPost, "/label", label, nil)
}

func (d *dispatcher) taskInRepository(ctx context.Context, id, repo string) (bool, error) {
	actual, ok, err := d.repoForTask(ctx, id)
	return ok && strings.EqualFold(actual, repo), err
}

// A saved or related child belongs to its parent's scheduler. Standalone
// prerequisites enter the ordinary author queue after the source is parked.
func (d *projectDispatcher) queuePrerequisite(ctx context.Context, id, repo string) error {
	task, err := d.workflowTask(ctx, id)
	if err != nil || task.Status != "backlog" {
		return err
	}
	parent, err := d.workflowMembership(ctx, id)
	if err != nil || parent != "" {
		return err
	}
	links, err := d.relations(ctx, id)
	if err != nil {
		return err
	}
	for _, rel := range links {
		if rel.Type == "subtask" {
			return nil
		}
	}
	sameRepo, err := d.taskInRepository(ctx, id, repo)
	if err != nil {
		return err
	}
	if !sameRepo {
		return nil // Standalone work in another repository follows its own queue.
	}
	manual, err := d.manualTask(ctx, id)
	if err != nil || manual {
		return err
	}
	work, err := d.cardHistory(ctx, id)
	if err != nil {
		return err
	}
	if err := d.workflowGate(ctx, id); err != nil {
		return err
	}
	_, err = d.moveTicket(ctx, id, "backlog", "backlog-promoted", work.enteredAt, false)
	return err
}
