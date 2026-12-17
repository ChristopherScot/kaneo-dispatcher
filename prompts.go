package main

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ChristopherScot/kaneo-dispatcher/internal/protocol"
)

//go:embed prompts/*.md
var promptTemplates embed.FS

//go:embed prompts/specialist.md
var specialistTemplate string

const reworkHeadline = "Sent back for rework"

const maxPromptBytes = 64 << 10
const commandStoreBudget = 768 << 10     // new snapshots
const commandMetadataBudget = 1000 << 10 // progress can use reserved headroom

type commandPrompt = protocol.Prompt
type promptTask = protocol.Task
type promptComment = protocol.Comment
type promptPayload = protocol.Payload

func digest(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

func (flow dispatchFlow) snapshotPrompt(ctx context.Context, d *projectDispatcher, id, repo, stage, resumeDependency string, operatorRework bool, sync *baseSync) (*commandPrompt, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	var task struct {
		promptTask
		WorkspaceID string `json:"workspaceId"`
		Number      int    `json:"number"`
	}
	if err := d.kaneo(ctx, "/task/"+url.PathEscape(id), &task); err != nil {
		return nil, err
	}
	if task.ID != id || task.Project != d.project {
		return nil, errCardChanged
	}
	branch, err := d.assignBranch(ctx, repo, id, task.Number, task.Title)
	if err != nil {
		return nil, err
	}
	payload := promptPayload{Version: 1, Task: task.promptTask, Repo: repo, Stage: stage, Branch: branch, Comments: []promptComment{}}
	var activities []promptComment
	if err := d.kaneo(ctx, "/activity/"+url.PathEscape(id), &activities); err != nil {
		return nil, err
	}
	if activities == nil {
		return nil, fmt.Errorf("task activity is not an array")
	}
	for _, activity := range activities {
		if activity.Type == "comment" {
			payload.Comments = append(payload.Comments, activity)
			if strings.HasPrefix(activity.Content, reworkHeadline) {
				payload.Reworks++
			}
		}
	}
	repository, err := d.ownedRepository(ctx, repo)
	if err != nil {
		return nil, err
	}
	if repository.DefaultBranch == "" {
		return nil, fmt.Errorf("repository has no default branch")
	}
	payload.Base = repository.DefaultBranch
	payload.BaseSHA, err = d.baseSHA(ctx, repo, payload.Base)
	if err != nil {
		return nil, err
	}
	payload.BranchSHA, err = d.branchSHA(ctx, repo, payload.Branch)
	if err != nil {
		return nil, err
	}
	pr, err := d.pullRequestOn(ctx, repo, payload.Branch)
	if err != nil {
		return nil, err
	}
	// Closed/merged historical PRs are not revision targets.
	if pr != nil && pr.MergedAt == nil && pr.State == "open" {
		payload.PR, payload.HeadSHA = pr.Number, pr.Head.SHA
		if payload.HeadSHA == "" || payload.HeadSHA != payload.BranchSHA {
			return nil, blocked("PR branch changed while constructing command")
		}
	}
	// Older v1 workers require positive timing fields during rolling upgrades.
	// Current workers run under their caller’s cancellation context.
	template := ""
	mode := stage
	switch stage {
	case "author":
		payload.TimeoutSeconds, payload.Result = int((3 * time.Hour).Seconds()), "author-v1"
		if payload.PR > 0 {
			switch {
			case !operatorRework && sync != nil && sync.PR == payload.PR && sync.Head == payload.HeadSHA:
				mode, template = "resume", "base-sync"
			case operatorRework:
				mode = "rework"
			case payload.Reworks == 0 || resumeDependency != "":
				// An open PR can contain unfinished work. Only an author
				// execution may report completion; PR existence cannot.
				mode = "resume"
			case payload.Reworks >= 2:
				mode = "blocked"
			default:
				mode = "rework"
			}
		} else if payload.BranchSHA != "" {
			var comparison struct {
				Ahead *int `json:"ahead_by"`
			}
			if err := d.github(ctx, "/repos/"+repo+"/compare/"+payload.BaseSHA+"..."+payload.BranchSHA, &comparison); err != nil {
				return nil, err
			}
			if comparison.Ahead == nil || *comparison.Ahead < 0 {
				return nil, fmt.Errorf("invalid branch comparison")
			}
			if *comparison.Ahead > 0 {
				mode = "resume"
			}
		}
	case "test", "merge":
		if payload.PR == 0 {
			return nil, blocked("no open same-repository PR for %s", id)
		}
		payload.TimeoutSeconds = 2700
		payload.Result = "test-verdict-v1"
		if stage == "merge" {
			mode, payload.Result = "review", "merge-verdict-v2"
			payload.TimeoutSeconds = int((90 * time.Minute).Seconds())
			payload.VerificationSeconds = int((30 * time.Minute).Seconds())
		}
	default:
		return nil, fmt.Errorf("unknown stage %q", stage)
	}
	if resumeDependency != "" && mode == "resume" {
		depRepo, ok, err := d.repoForTask(ctx, resumeDependency)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, blocked("prerequisite repository changed")
		}
		if strings.EqualFold(depRepo, repo) {
			payload.RequiredBase = payload.BaseSHA
		}
	}
	if stage == "author" && payload.PR > 0 && mode != "blocked" && !operatorRework {
		payload.RequiredBase = payload.BaseSHA
	}
	payload.Mode = mode
	instructions := "Do not invoke Claude for this command. Report the dispatcher-selected author outcome."
	if mode != "blocked" {
		if template == "" {
			template = mode
		}
		raw, err := promptTemplates.ReadFile("prompts/" + template + ".md")
		if err != nil {
			return nil, err
		}
		dependency, err := promptTemplates.ReadFile("prompts/dependency.md")
		if err != nil {
			return nil, err
		}
		instructions = string(raw)
		payload.DependencyInstructions = string(dependency)
		if flow.version >= 2 && !operatorRework && (stage == "test" || stage == "author" && template != "base-sync") {
			proposal, err := promptTemplates.ReadFile("prompts/prerequisite.md")
			if err != nil {
				return nil, err
			}
			payload.AllowProposal = true
			payload.DependencyInstructions += "\n" + string(proposal)
		}
		parent, err := d.workflowMembership(ctx, id)
		if err != nil {
			return nil, err
		}
		if parent != "" && parent != id {
			_, state, err := loadWorkflow(ctx, d.stateMaps, parent)
			if err != nil {
				return nil, err
			}
			if state == nil {
				return nil, errCardChanged
			}
			for _, sibling := range state.Order[state.Index:] {
				if sibling == id {
					continue
				}
				siblingTask, err := d.workflowTask(ctx, sibling)
				if err != nil {
					return nil, err
				}
				payload.Siblings = append(payload.Siblings, protocol.RelatedTask{ID: sibling, Number: siblingTask.Number, Title: siblingTask.Title})
			}
		}
	}
	if mode == "review" {
		if len(d.review.reviewers) == 0 {
			return nil, fmt.Errorf("review profile not configured for project %s", d.project)
		}
		payload.BlockedReviewInstructions = "For an incomplete review, use VERDICT: BLOCKED as the final line. Name the missing evidence and how to obtain it. Use RISKY for a completed review that needs a human risk decision."
	}
	if payload.RequiredBase != "" {
		instructions += "\nEnsure the existing task branch contains the frozen default-branch commit " + payload.RequiredBase + " before pushing. Merge it if necessary, resolve conflicts, preserve the existing PR and run the ticket checks on the result."
	}
	templateHash := digest(instructions + payload.DependencyInstructions + payload.BlockedReviewInstructions)
	boardURL := envOr("KANEO_WEB_URL", "https://kaneo.home.chrisscotmartin.com")
	// The short /dashboard/task/ route cannot resolve a raw task ID.
	// Keep a plain reference if Kaneo omits the workspace.
	taskRef := id
	if task.WorkspaceID != "" {
		taskRef = fmt.Sprintf("%s/dashboard/workspace/%s/project/%s/task/%s",
			strings.TrimRight(boardURL, "/"), url.PathEscape(task.WorkspaceID), url.PathEscape(task.Project), url.PathEscape(id))
	}
	// Only shared and reviewer assignment templates are substituted. The worker
	// appends ticket/comment text as JSON data, without template processing.
	snapshot := strings.NewReplacer(
		"{{task}}", id, "{{repo}}", repo, "{{branch}}", payload.Branch,
		"{{head_sha}}", payload.HeadSHA, "{{base_sha}}", payload.BaseSHA, "{{pr}}", fmt.Sprint(payload.PR),
		"{{board_url}}", boardURL, "{{task_ref}}", taskRef,
	)
	payload.Instructions = snapshot.Replace(instructions)
	if mode == "review" {
		payload.SpecialistInstructions = snapshot.Replace(specialistTemplate)
		for _, reviewer := range d.review.reviewers {
			reviewer.Prompt = snapshot.Replace(reviewer.Prompt)
			payload.Reviewers = append(payload.Reviewers, reviewer)
		}
		templateHash = digest(templateHash + specialistTemplate + d.review.digest)
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if len(raw) > maxPromptBytes {
		return nil, blocked("prompt and ticket context exceed %d bytes", maxPromptBytes)
	}
	return &commandPrompt{Template: mode, TemplateDigest: templateHash, Digest: digest(string(raw)), Payload: string(raw)}, nil
}

// branchSHA is the commit at the head of branch ref in repo, or "" when the
// repository has no such branch. Only a failed lookup is an error.
func (d *dispatcher) branchSHA(ctx context.Context, repo, ref string) (string, error) {
	var reference struct {
		Ref    string `json:"ref"`
		Object struct {
			SHA  string `json:"sha"`
			Type string `json:"type"`
		} `json:"object"`
	}
	err := d.github(ctx, "/repos/"+repo+"/git/ref/heads/"+url.PathEscape(ref), &reference)
	var status *httpStatusError
	if errors.As(err, &status) && status.Code == http.StatusNotFound {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if reference.Ref != "refs/heads/"+ref || reference.Object.Type != "commit" || reference.Object.SHA == "" {
		return "", fmt.Errorf("invalid branch reference for %s", ref)
	}
	return reference.Object.SHA, nil
}

// baseSHA is branchSHA for a branch work is measured against, which a
// repository cannot be without.
func (d *dispatcher) baseSHA(ctx context.Context, repo, base string) (string, error) {
	sha, err := d.branchSHA(ctx, repo, base)
	if err == nil && sha == "" {
		err = fmt.Errorf("repository %s has no %s branch", repo, base)
	}
	return sha, err
}

// A fetch does not start work or change the command. The worker saves the
// exact payload locally before asking the existing endpoint to start it.
func (d *dispatcher) workerPrompt(w http.ResponseWriter, r *http.Request) {
	if !d.authorizedWorker(w, r) {
		return
	}
	var request protocol.Request
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || request.Version != 1 || request.Task == "" || request.Command == "" {
		http.Error(w, "invalid prompt request", 400)
		return
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		http.Error(w, "expected one request", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	cm, err := d.commandStore(ctx)
	if err != nil {
		http.Error(w, "command store unavailable", 503)
		return
	}
	command, err := readCommand(cm, request.Task)
	if err != nil || command == nil || command.ID != request.Command || command.Prompt == nil || command.Prompt.Payload == "" || (command.Phase != "issued" && command.Phase != "running") {
		http.Error(w, "command has no available prompt", 409)
		return
	}
	if _, err := d.commandScope(request.Task, command); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	if err := d.requireRepository(command.Repo); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(protocol.Command{Version: protocol.Version, Task: request.Task, Command: command.ID, Repo: command.Repo, Stage: command.Stage, Prompt: *command.Prompt})
}

func (d *dispatcher) validatePromptStart(ctx context.Context, command *workerCommand, suppliedDigest string) error {
	if _, err := d.ownedRepository(ctx, command.Repo); err != nil {
		return err
	}
	if command.Prompt == nil {
		return nil
	} // pre-upgrade command already in flight
	if command.Prompt.Payload == "" || suppliedDigest != command.Prompt.Digest || digest(command.Prompt.Payload) != command.Prompt.Digest {
		return blocked("worker has not acknowledged the command's prompt snapshot")
	}
	var payload promptPayload
	if err := json.Unmarshal([]byte(command.Prompt.Payload), &payload); err != nil {
		return err
	}
	base, err := d.baseSHA(ctx, command.Repo, payload.Base)
	if err != nil {
		return err
	}
	branch, err := d.branchSHA(ctx, command.Repo, payload.Branch)
	if err != nil {
		return err
	}
	if branch != payload.BranchSHA {
		return blocked("prompt's repository revision changed; await a replacement command")
	}
	pr, err := d.pullRequestOn(ctx, command.Repo, payload.Branch)
	if err != nil {
		return err
	}
	if payload.PR > 0 {
		if pr == nil || pr.Number != payload.PR || pr.State != "open" || pr.MergedAt != nil || pr.Head.SHA != payload.HeadSHA {
			return blocked("prompt's PR changed; await a replacement command")
		}
	} else if pr != nil && pr.State == "open" {
		return blocked("a PR appeared after this prompt was selected")
	}
	if payload.Stage == "test" || payload.Stage == "merge" {
		if err := d.checkBase(ctx, command.Repo, payload.PR, base, branch); err != nil {
			return err
		}
	}
	if base != payload.BaseSHA {
		return blocked("prompt's repository revision changed; await a replacement command")
	}
	return nil
}
