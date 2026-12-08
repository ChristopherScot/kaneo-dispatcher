package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
)

const verificationWorkflow = ".github/workflows/verify-worker-job.yml"
const verifyInstructions = "\nThe verification record below is dispatcher-validated CI data for this PR revision. Cite the run and distinguish passed, failed, and skipped checks. Missing capabilities or disputed ownership of a criterion require a BLOCKED verdict or an existing prerequisite. Report FAIL only for a demonstrated product failure.\n"

type ciEvidence struct {
	Version     int               `json:"version"`
	Repository  string            `json:"repository"`
	HeadSHA     string            `json:"headSHA"`
	ImageDigest string            `json:"imageDigest"`
	RunURL      string            `json:"runURL"`
	Checks      map[string]string `json:"checks"`
}
type verification struct {
	Repo     string      `json:"repo"`
	PR       int         `json:"pr"`
	Head     string      `json:"head"`
	Criteria string      `json:"criteria"`
	Evidence *ciEvidence `json:"evidence,omitempty"`
}

func criteriaHash(task promptTask) string {
	var description any = task.Description
	var markdown *string
	if json.Unmarshal(task.Description, &markdown) == nil && markdown != nil {
		description = strings.TrimSpace(*markdown)
	}
	raw, _ := json.Marshal([]any{task.Title, description})
	return digest(string(raw))
}
func (v verification) matches(p promptPayload) bool {
	return v.Repo == p.Repo && v.PR == p.PR && v.Head == p.HeadSHA && v.Criteria == criteriaHash(p.Task)
}

// The approved producer runs only for homelab worker changes. List both sides
// of renames and paginate; an unrelated documentation PR has no worker image.
func (d *dispatcher) needsWorkerEvidence(ctx context.Context, p promptPayload) (bool, error) {
	if !strings.EqualFold(p.Repo, "ChristopherScot/homelab") {
		return false, nil
	}
	for page := 1; page <= 30; page++ {
		var files []struct {
			Filename string
			Previous string `json:"previous_filename"`
		}
		if err := d.github(ctx, fmt.Sprintf("/repos/%s/pulls/%d/files?per_page=100&page=%d", p.Repo, p.PR, page), &files); err != nil {
			return false, err
		}
		for _, f := range files {
			for _, name := range []string{f.Filename, f.Previous} {
				if strings.HasPrefix(name, "claude-pods/") || name == verificationWorkflow {
					return true, nil
				}
			}
		}
		if len(files) < 100 {
			return false, nil
		}
	}
	return false, fmt.Errorf("PR file list exceeds GitHub pagination limit")
}

var errCriteriaChanged = errors.New("Ticket criteria changed. Returning to In Review for a fresh test.")

type evidenceHold string

func (e evidenceHold) Error() string { return string(e) }
func (d *dispatcher) fetchWorkerEvidence(ctx context.Context, p promptPayload, entered time.Time) (*ciEvidence, error) {
	root := "/repos/" + p.Repo
	// A PR can change its own workflow or verifier. Only trust the producer
	// the default branch approved, including its executable launcher input.
	for _, file := range []string{verificationWorkflow, "claude-pods/worker/verify-job.sh", "claude-pods/worker/run-job.sh"} {
		var base, head struct{ SHA string }
		for _, source := range []struct {
			ref string
			out *struct{ SHA string }
		}{{p.BaseSHA, &base}, {p.HeadSHA, &head}} {
			if err := d.github(ctx, root+"/contents/"+file+"?ref="+url.QueryEscape(source.ref), source.out); err != nil {
				var status *httpStatusError
				if errors.As(err, &status) && status.Code == http.StatusNotFound {
					return nil, evidenceHold("Missing approved worker verifier file " + file + " at " + source.ref + ". Review the verifier change independently.")
				}
				return nil, err
			}
		}
		if base.SHA == "" || head.SHA != base.SHA {
			return nil, evidenceHold("The PR changes the approved CI verifier. Independently review the verifier before relying on its result.")
		}
	}
	run, err := d.latestPRRun(ctx, p.Repo, p.PR, p.HeadSHA, "verify-worker-job.yml")
	if err != nil {
		return nil, err
	}
	if run != nil {
		if run.Status != "completed" {
			return nil, blocked("waiting for worker verification run %d", run.ID)
		}
		link := run.link(p.Repo)
		var arts struct {
			Artifacts []struct {
				ID      int64
				Name    string
				Expired bool
				Size    int64 `json:"size_in_bytes"`
			}
		}
		if err := d.github(ctx, fmt.Sprintf("%s/actions/runs/%d/artifacts?name=worker-job-evidence", root, run.ID), &arts); err != nil {
			return nil, err
		}
		if len(arts.Artifacts) != 1 {
			return nil, evidenceHold("No unique worker-job evidence artifact. Inspect " + link + " and rerun the verification.")
		}
		a := arts.Artifacts[0]
		if a.Name != "worker-job-evidence" || a.Expired || a.Size <= 0 || a.Size > 65536 {
			return nil, evidenceHold("Worker-job evidence is expired or invalid: " + link)
		}
		data, err := d.evidenceArchive(ctx, fmt.Sprintf("%s/actions/artifacts/%d/zip", root, a.ID))
		if err != nil {
			return nil, err
		}
		e, err := decodeEvidence(data, p.Repo, p.HeadSHA, link)
		if err != nil {
			return nil, evidenceHold("Invalid worker-job evidence at " + link + ": " + err.Error())
		}
		// Infrastructure failures are not evidence of a product defect.
		if run.Conclusion != "success" && !(run.Conclusion == "failure" && e.failed()) {
			return nil, evidenceHold("Worker verification did not finish successfully. Inspect " + link)
		}
		if e.failed() && run.Conclusion != "failure" {
			return nil, evidenceHold("Workflow conclusion disagrees with failed checks: " + link)
		}
		for _, check := range []string{"admitted-credentials", "pod-wide-mount-regression", "container-credentials"} {
			if e.Checks[check] == "skipped" && !e.failed() {
				return nil, evidenceHold("Required worker verification was skipped: " + check + " at " + link)
			}
		}
		return e, nil
	}
	if !entered.IsZero() && time.Since(entered) < d.unclaimed {
		return nil, blocked("waiting for GitHub to index worker verification")
	}
	return nil, evidenceHold("Missing worker verification for this PR head. Run the worker verification on the PR and return the card to In Review.")
}
func (e *ciEvidence) failed() bool {
	for _, v := range e.Checks {
		if v == "failed" {
			return true
		}
	}
	return false
}

var imageDigest = regexp.MustCompile("^sha256:[a-f0-9]{64}$")

func decodeEvidence(data []byte, repo, sha, link string) (*ciEvidence, error) {
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	if len(z.File) != 1 || z.File[0].Name != "worker-job-evidence.json" || z.File[0].UncompressedSize64 > 8192 {
		return nil, errors.New("unexpected artifact contents")
	}
	f, err := z.File[0].Open()
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 8193))
	if err != nil {
		return nil, err
	}
	var e ciEvidence
	if len(raw) > 8192 || json.Unmarshal(raw, &e) != nil || e.Version != 1 || e.Repository != repo || e.HeadSHA != sha || e.RunURL != link || !imageDigest.MatchString(e.ImageDigest) {
		return nil, errors.New("receipt identity mismatch")
	}
	if len(e.Checks) != 4 {
		return nil, errors.New("unexpected check set")
	}
	for _, name := range []string{"admitted-credentials", "pod-wide-mount-regression", "container-credentials", "dispatcher-recovery"} {
		switch e.Checks[name] {
		case "passed", "failed", "skipped":
		default:
			return nil, fmt.Errorf("missing or invalid check %s", name)
		}
	}
	return &e, nil
}

// GitHub redirects to a signed blob URL. The API credential belongs only on
// the initial request; signed URLs and upstream bodies must not enter logs.
func (d *dispatcher) evidenceArchive(ctx context.Context, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", d.githubURL+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+d.ghToken)
	client := *d.client
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) > 3 || req.URL.Scheme != "https" || req.URL.User != nil {
			return http.ErrUseLastResponse
		}
		req.Header.Del("Authorization")
		return nil
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("unable to download CI artifact")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("artifact download returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if len(data) > 65536 {
		return nil, errors.New("CI artifact exceeds size limit")
	}
	return data, err
}

// Test and review retain a small receipt after the large prompt is pruned.
// A second review attempt on the same ticket still sees the tested contract.
func (d *projectDispatcher) bindVerification(ctx context.Context, cmd, old *workerCommand) error {
	if cmd.Stage != "test" && cmd.Stage != "merge" {
		return nil
	}
	var p promptPayload
	if err := json.Unmarshal([]byte(cmd.Prompt.Payload), &p); err != nil {
		return err
	}
	v := &verification{Repo: p.Repo, PR: p.PR, Head: p.HeadSHA, Criteria: criteriaHash(p.Task)}
	if cmd.Stage == "merge" && old != nil && old.Phase == basePending && old.Verification == nil {
		return evidenceHold("The pending base update has no passing test receipt. Return the card to In Review to test its current head.")
	}
	if cmd.Stage == "merge" && old != nil && old.Verification != nil {
		tested := old.Verification
		if tested.Repo != v.Repo || tested.PR != v.PR || tested.Head != v.Head {
			return evidenceHold("The PR or tested revision changed. Return the card to In Review to test the current contract.")
		}
		if old.Stage == "test" && old.Outcome != "test-succeeded" {
			return evidenceHold("The preceding test did not pass. Return the card to In Review.")
		}
		if tested.Criteria != v.Criteria {
			return errCriteriaChanged
		}
		// Preserve the test's exact artifact, even if a job was rerun afterwards.
		v = old.Verification
	} else {
		needed, err := d.needsWorkerEvidence(ctx, p)
		if err != nil {
			return err
		}
		if needed {
			if cmd.Stage == "merge" {
				return evidenceHold("There is no verified test receipt for this worker PR. Return the card to In Review.")
			}
			v.Evidence, err = d.fetchWorkerEvidence(ctx, p, cmd.Visit)
			if err != nil {
				return err
			}
		}
	}
	cmd.Verification = v
	if v.Evidence != nil {
		raw, err := json.Marshal(v.Evidence)
		if err != nil {
			return err
		}
		return appendContract(cmd.Prompt, verifyInstructions+string(raw))
	}
	return nil
}

// Extend the frozen contract before issuance. Existing workers already render
// Instructions; none of the verification policy depends on a worker upgrade.
func appendContract(prompt *commandPrompt, extra string) error {
	var p promptPayload
	if err := json.Unmarshal([]byte(prompt.Payload), &p); err != nil {
		return err
	}
	p.Instructions += extra
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	if len(raw) > maxPromptBytes {
		return blocked("extended prompt exceeds %d bytes", maxPromptBytes)
	}
	prompt.Payload = string(raw)
	prompt.Digest = digest(prompt.Payload)
	prompt.TemplateDigest = digest(prompt.TemplateDigest + extra)
	return nil
}

// Panel verdicts may arrive as a rework note followed by a failed outcome.
// Check the note too, before it can count against the author's budget.
func (cmd *workerCommand) checksReviewCriteria(report workerReport) bool {
	if cmd.Stage != "merge" || cmd.Phase != "running" || cmd.Verification == nil {
		return false
	}
	switch report.Event {
	case "merge-authorize":
		return true
	case "merge-failed", "merge-blocked", "merge-dependency":
		return cmd.MergePR == 0 && cmd.Change == nil
	case "note":
		return report.NoteKind == "rework" && cmd.MergePR == 0 && cmd.Change == nil
	default:
		return false
	}
}

// A stale test result cannot authorize a merge. Finish the command through
// the usual guarded move so a retry cannot act on its old authorization.
func (d *projectDispatcher) retestCriteria(ctx context.Context, cm *corev1.ConfigMap, cmd *workerCommand, task string) error {
	if cmd.MergePR != 0 {
		return blocked("merge already authorized; reconcile its outcome")
	}
	_, generation := d.kaneoLimit.state()
	note := errCriteriaChanged.Error() + " (ticket visit " + cmd.Visit.UTC().Format(time.RFC3339Nano) + ")"
	if err := d.verificationNote(ctx, task, note, false); err != nil {
		return err
	}
	report := workerReport{Task: task, Command: cmd.ID, Event: "criteria-changed"}
	if err := d.transitionReport(ctx, cm, cmd, report, "redirect", generation, nil); err != nil {
		return err
	}
	return blocked("%s", errCriteriaChanged)
}

func (d *projectDispatcher) holdVerification(ctx context.Context, id, column string, work workState, stage, reason string) error {
	note := "Verification held: " + reason + " (ticket visit " + work.enteredAt.UTC().Format(time.RFC3339Nano) + ")"
	if err := d.verificationNote(ctx, id, note, false); err != nil {
		return err
	}
	changed, err := d.moveTicket(ctx, id, column, stage+"-blocked", work.enteredAt, false)
	if err != nil {
		return err
	}
	if !changed {
		return errCardChanged
	}
	return blocked("%s", reason)
}

func (d *dispatcher) verificationNote(ctx context.Context, id, text string, rework bool) error {
	var acts []promptComment
	if err := d.kaneo(ctx, "/activity/"+url.PathEscape(id), &acts); err != nil {
		return err
	}
	if rework {
		text = reworkHeadline + ": " + text
	}
	for _, a := range acts {
		if a.Type == "comment" && a.Content == text {
			return nil
		}
	}
	return d.kaneoRequest(ctx, http.MethodPost, "/comment/"+url.PathEscape(id), map[string]string{"content": text}, nil)
}

// Persist the normal terminal transition but refuse the original success or
// authorization RPC. An accepted authorization response permits a GitHub write.
func (d *dispatcher) refuseVerdict(ctx context.Context, cmd *workerCommand, report workerReport, reason string, rework bool) error {
	if cmd.Phase != "running" || cmd.MergePR != 0 {
		return blocked("command cannot be redirected after merge authorization")
	}
	if err := d.verificationNote(ctx, report.Task, reason+" (command "+cmd.ID+")", rework); err != nil {
		return err
	}
	event := cmd.Stage + "-blocked"
	if rework {
		event = cmd.Stage + "-failed"
	}
	if err := d.acceptReport(ctx, workerReport{Task: report.Task, Command: report.Command, Event: event}); err != nil {
		return err
	}
	return blocked("%s", reason)
}

type prWorkflowRun struct {
	ID                       int64
	Status, Conclusion, Path string
	SHA                      string `json:"head_sha"`
	HeadRepo                 struct {
		FullName string `json:"full_name"`
	} `json:"head_repository"`
	PRs []struct{ Number int } `json:"pull_requests"`
}

func (r *prWorkflowRun) link(repo string) string {
	return fmt.Sprintf("https://github.com/%s/actions/runs/%d", repo, r.ID)
}
func (d *dispatcher) latestPRRun(ctx context.Context, repo string, pr int, head, workflow string) (*prWorkflowRun, error) {
	var response struct {
		Runs []prWorkflowRun `json:"workflow_runs"`
	}
	if err := d.github(ctx, "/repos/"+repo+"/actions/workflows/"+workflow+"/runs?event=pull_request&per_page=100&head_sha="+url.QueryEscape(head), &response); err != nil {
		return nil, err
	}
	for i := range response.Runs {
		r := &response.Runs[i]
		if r.ID <= 0 || r.Path != ".github/workflows/"+workflow || r.SHA != head || !strings.EqualFold(r.HeadRepo.FullName, repo) {
			continue
		}
		for _, p := range r.PRs {
			if p.Number == pr {
				return r, nil
			}
		}
	}
	return nil, nil
}
