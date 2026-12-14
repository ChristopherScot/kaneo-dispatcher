package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hiddeco/sshsig"
	"golang.org/x/crypto/ssh"
	corev1 "k8s.io/api/core/v1"
)

const changeNamespace = "kaneo-change-v1"

// A decision applies to one visit, one PR, and the delta from its reviewed head.
type changeRequest struct {
	Criteria  string    `json:"criteria"`
	Project   string    `json:"project"`
	Task      string    `json:"task"`
	Command   string    `json:"command"`
	Hold      time.Time `json:"hold"`
	Repo      string    `json:"repo"`
	PR        int       `json:"pr"`
	Head      string    `json:"head"`
	Change    string    `json:"change"`
	Paths     []string  `json:"paths"`
	Workflows []string  `json:"workflows"`
	Merge     bool      `json:"mergeWhenVerified"`
}

type operatorChange struct {
	changeRequest
	Operator    string   `json:"operator"`
	Fingerprint string   `json:"fingerprint"`
	Digest      string   `json:"digest"`
	RunLinks    []string `json:"runLinks,omitempty"`
}

var changeID = regexp.MustCompile("^[A-Za-z0-9_-]{1,128}$")
var gitSHA = regexp.MustCompile("^[a-f0-9]{40}$")
var workflowName = regexp.MustCompile("^[A-Za-z0-9_-][A-Za-z0-9_.-]{0,120}[.]ya?ml$")

func (r changeRequest) valid() bool {
	if len(r.Criteria) != 64 || !changeID.MatchString(r.Project) || !changeID.MatchString(r.Task) || !changeID.MatchString(r.Command) || r.Hold.IsZero() || r.PR <= 0 || !gitSHA.MatchString(r.Head) || strings.TrimSpace(r.Change) == "" || len(r.Change) > 2048 || strings.Contains(r.Change, "{{") || len(r.Paths) == 0 || len(r.Paths) > 32 || len(r.Workflows) == 0 || len(r.Workflows) > 8 {
		return false
	}
	for _, p := range r.Paths {
		if p == "." || !fs.ValidPath(p) || len(p) > 256 || strings.ContainsAny(p, "*?[]{}\\\r\n") {
			return false
		}
	}
	for _, w := range r.Workflows {
		if !workflowName.MatchString(w) {
			return false
		}
	}
	return true
}

func decodeOne(r io.Reader, target any) error {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return errors.New("expected one JSON value")
	}
	return nil
}

// Cache revocations and failures for at most one minute. An unauthenticated
// caller cannot turn locally valid signatures into an unbounded GitHub poll.
type operatorKeys struct {
	mu           sync.Mutex
	until        time.Time
	fingerprints map[string]bool
	err          error
}

func (d *dispatcher) registeredOperator(ctx context.Context, fingerprint string) (bool, error) {
	cache := &d.operatorKeys
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if time.Now().After(cache.until) {
		var keys []struct{ Key string }
		cache.err = d.github(ctx, "/users/"+url.PathEscape(d.owner)+"/keys?per_page=100", &keys)
		cache.fingerprints = make(map[string]bool)
		for _, key := range keys {
			pub, _, _, _, err := ssh.ParseAuthorizedKey([]byte(key.Key))
			if err == nil {
				cache.fingerprints[ssh.FingerprintSHA256(pub)] = true
			}
		}
		cache.until = time.Now().Add(time.Minute)
	}
	return cache.fingerprints[fingerprint], cache.err
}

func (d *dispatcher) operatorRequest(w http.ResponseWriter, r *http.Request) {
	var env struct{ Request, Signature string }
	var req changeRequest
	prepare := r.URL.Path == "/operator-change/prepare"
	if decodeOne(http.MaxBytesReader(w, r.Body, 24<<10), &env) != nil || decodeOne(strings.NewReader(env.Request), &req) != nil || !changeID.MatchString(req.Task) || !prepare && (!req.valid() || !d.repositoryAllowed(req.Repo)) {
		http.Error(w, "invalid change request", 400)
		return
	}
	// Use separate signing domains so preparing a request can never authorize it.
	namespace := changeNamespace
	if prepare {
		namespace += "-prepare"
	}
	sig, err := sshsig.Unarmor([]byte(env.Signature))
	if err != nil || sshsig.Verify(strings.NewReader(env.Request), sig, sig.PublicKey, sshsig.HashSHA512, namespace) != nil {
		http.Error(w, "invalid operator signature", 403)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	fingerprint := ssh.FingerprintSHA256(sig.PublicKey)
	ok, err := d.registeredOperator(ctx, fingerprint)
	if err != nil {
		http.Error(w, "cannot verify operator identity", 503)
		return
	}
	if !ok {
		http.Error(w, "unregistered operator key", 403)
		return
	}
	cm, err := d.commandStore(ctx)
	if err != nil {
		http.Error(w, "command store unavailable", 503)
		return
	}
	cmd, err := readCommand(cm, req.Task)
	if err == nil && cmd == nil {
		err = blocked("no previous command for this task")
	}
	if err == nil && prepare {
		var target changeRequest
		target, err = d.changeTarget(ctx, req.Task, cmd)
		if err == nil {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			_ = json.NewEncoder(w).Encode(target)
			return
		}
	} else if err == nil {
		decision := &operatorChange{changeRequest: req, Operator: d.owner, Fingerprint: fingerprint, Digest: digest(env.Request)}
		err = d.requestChange(ctx, cm, cmd, decision)
		if err == nil {
			w.WriteHeader(http.StatusAccepted)
			return
		}
	}
	if errors.Is(err, errCardChanged) || errors.Is(err, errWorkflowBlocked) || errors.Is(err, errWorkStarted) {
		http.Error(w, err.Error(), 409)
		return
	}
	http.Error(w, "unable to read or persist operator change; retry the same signed request", 503)
}

func (d *dispatcher) changeTarget(ctx context.Context, id string, cmd *workerCommand) (changeRequest, error) {
	var target changeRequest
	if cmd.MergePR != 0 {
		return target, blocked("outstanding merge requires recovery")
	}
	var task struct {
		promptTask
		Status string
	}
	if err := d.kaneo(ctx, "/task/"+url.PathEscape(id), &task); err != nil {
		return target, err
	}
	if task.ID != id || task.Project != cmd.Project || task.Status != "needs-human-review" {
		return target, errCardChanged
	}
	h, err := d.cardHistory(ctx, id)
	if err != nil {
		return target, err
	}
	// A later visit invalidates the original reports. Submission must
	// also verify that the previous worker has stopped writing to GitHub.
	if cmd.Phase != "finished" && !((cmd.Phase == "running" || cmd.Phase == "issued" || cmd.Phase == basePending) && h.enteredAt.After(cmd.Visit)) {
		return target, blocked("previous command outcome is unresolved")
	}
	repo, ok, err := d.repoForTask(ctx, id)
	if err != nil {
		return target, err
	}
	if !ok || repo != cmd.Repo || !d.repositoryAllowed(repo) {
		return target, blocked("ticket repository changed")
	}
	pr, err := d.taskPullRequest(ctx, repo, id)
	if err != nil {
		return target, err
	}
	repository, err := d.ownedRepository(ctx, repo)
	if err != nil {
		return target, err
	}
	if pr == nil || pr.State != "open" || pr.MergedAt != nil || pr.Base.Ref != repository.DefaultBranch || !strings.EqualFold(pr.Base.Repo.FullName, repo) {
		return target, blocked("expected an open task PR against the default branch")
	}
	return changeRequest{Project: cmd.Project, Task: id, Command: cmd.ID, Repo: repo, PR: pr.Number, Head: pr.Head.SHA, Hold: h.enteredAt, Criteria: criteriaHash(task.promptTask)}, nil
}

func (d *dispatcher) requestChange(ctx context.Context, cm *corev1.ConfigMap, cmd *workerCommand, c *operatorChange) error {
	if cmd.Project != c.Project || cmd.Repo != c.Repo {
		return errCardChanged
	}
	scope, err := d.commandScope(c.Task, cmd)
	if err != nil {
		return err
	}
	if cmd.Change != nil && cmd.Change.Digest == c.Digest {
		if cmd.ID != c.Command {
			return nil
		}
		return scope.queueChange(ctx, c)
	}
	target, err := d.changeTarget(ctx, c.Task, cmd)
	if err != nil {
		return err
	}
	if target.Command != c.Command || target.Criteria != c.Criteria || target.Head != c.Head || target.PR != c.PR || !target.Hold.Equal(c.Hold) {
		return errCardChanged
	}
	if cmd.Change != nil && cmd.Change.Hold.Equal(c.Hold) {
		return blocked("a decision already exists for this hold")
	}
	if cmd.Phase == "issued" || cmd.Phase == "running" {
		if err := d.settleJob(ctx, cmd); err != nil {
			return err
		}
	}
	if cmd.Phase != "finished" {
		cmd.Phase = "finished"
		cmd.Outcome = cmd.Stage + "-blocked"
		cmd.Column = "needs-human-review"
		cmd.Visit = c.Hold
		if cmd.Prompt != nil {
			cmd.Prompt.Payload = ""
		}
	}
	cmd.Change = c
	if err := d.saveCommandRecord(ctx, cm, c.Task, cmd); err != nil {
		return err
	}
	return scope.queueChange(ctx, c)
}

func (d *projectDispatcher) queueChange(ctx context.Context, c *operatorChange) error {
	t, err := d.workflowTask(ctx, c.Task)
	if err != nil {
		return err
	}

	h, err := d.cardHistory(ctx, c.Task)
	if err != nil {
		return err
	}
	if t.Status == "to-do" && h.previousVisit.Equal(c.Hold) {
		return nil
	}
	if t.Status != "needs-human-review" || !h.enteredAt.Equal(c.Hold) {
		return errCardChanged
	}
	note := fmt.Sprintf("Operator %s (%s) requested a revision of https://github.com/%s/pull/%d at %s. %s\nAllowed paths: %s\nRequired workflows: %s\nMerge after a fresh passing test and panel: %t. Decision %s.", c.Operator, c.Fingerprint, c.Repo, c.PR, c.Head, c.Change, strings.Join(c.Paths, ", "), strings.Join(c.Workflows, ", "), c.Merge, c.Digest)
	if err := d.verificationNote(ctx, c.Task, note, false); err != nil {
		return err
	}
	_, err = d.moveTicket(ctx, c.Task, t.Status, "operator-change-request", c.Hold, false)
	return err
}

// Review the entire revision against the operator's starting point, including
// the old name of a renamed file. GitHub caps comparison output at 300 files.
func (d *dispatcher) checkChangeDiff(ctx context.Context, c *operatorChange, head string) error {
	var diff struct {
		Status string
		Files  []struct {
			Filename string
			Previous string `json:"previous_filename"`
		}
	}
	if err := d.github(ctx, "/repos/"+c.Repo+"/compare/"+c.Head+"..."+head, &diff); err != nil {
		return err
	}
	if diff.Status != "ahead" || len(diff.Files) == 0 || len(diff.Files) >= 300 {
		return evidenceHold("The change must be a bounded forward revision of the authorized head.")
	}
	for _, f := range diff.Files {
		if !slices.Contains(c.Paths, f.Filename) || f.Previous != "" && !slices.Contains(c.Paths, f.Previous) {
			return evidenceHold("Revised PR exceeds authorized paths: " + f.Filename)
		}
	}
	return nil
}

func (d *projectDispatcher) bindChange(ctx context.Context, cmd, old *workerCommand, cm *corev1.ConfigMap, work workState) error {
	if old == nil || old.Change == nil {
		return nil
	}
	c := old.Change
	var p promptPayload
	if err := json.Unmarshal([]byte(cmd.Prompt.Payload), &p); err != nil {
		return err
	}
	if d.project != c.Project || p.Task.ID != c.Task || c.Repo != p.Repo || c.PR != p.PR || c.Criteria != criteriaHash(p.Task) {
		return evidenceHold("Operator decision no longer matches the ticket scope or PR. Request a new decision.")
	}
	retry := old.Stage == cmd.Stage && old.Visit.Equal(cmd.Visit) && (old.Outcome == "" || old.Outcome == "launch-rejected")
	switch cmd.Stage {
	case "author":
		if old.ID == c.Command {
			move, err := readMove(cm, c.Task)
			if err != nil {
				return err
			}
			if cmd.Column != "to-do" || move.From != "needs-human-review" || move.To != cmd.Column || !move.Visit.Equal(c.Hold) || !work.previousVisit.Equal(c.Hold) {
				return evidenceHold("This queue visit did not originate from the signed hold. Request a fresh decision.")
			}
		}
		if retry && p.HeadSHA != c.Head {
			if err := d.checkChangeDiff(ctx, c, p.HeadSHA); err != nil {
				return err
			}
		} else if (old.ID != c.Command && !retry) || p.HeadSHA != c.Head {
			return evidenceHold("A new operator decision is required for this author revision.")
		}
	case "test":
		if old.Outcome != "author-succeeded" && !retry {
			return evidenceHold("The authorized author must finish before testing.")
		}
		if err := d.checkChangeDiff(ctx, c, p.HeadSHA); err != nil {
			return err
		}
		// Some PRs have already started CI when the tester picks them up.
		// Preserve those run URLs on the card even if the runs are still pending.
		c.RunLinks = nil
		for _, workflow := range c.Workflows {
			run, err := d.latestPRRun(ctx, c.Repo, c.PR, p.HeadSHA, workflow)
			if err != nil {
				return changeCheckError(workflow, err)
			}
			if run != nil {
				c.RunLinks = append(c.RunLinks, run.link(c.Repo))
			}
		}
	case "merge":
		if (old.Outcome != "test-succeeded" && !retry) || old.Verification == nil || !old.Verification.matches(p) {
			return evidenceHold("The revised PR needs a fresh passing test before panel review.")
		}
		links, err := d.changeChecks(ctx, c, p.HeadSHA, cmd.Visit)
		if err != nil {
			return err
		}
		c.RunLinks = links
	}
	cmd.Change = c
	raw, err := json.Marshal(c.changeRequest)
	if err != nil {
		return err
	}
	instructions := "\nAuthenticated operator decision follows. Work only within its paths on this PR. Verify the requested fix and preserve the original review finding. Escalate a changed scope or new material risk using your stage's human-review verdict.\n"
	if cmd.Stage == "merge" && c.Merge {
		instructions += "For review rule 7, the operator has conditionally approved only the specific original finding addressed by this request. The panel may return MERGE for that finding after independently verifying its remediation and every required check on the revised head. Return RISKY for any unresolved finding, unapproved blast radius or new material risk.\n"
	}
	return appendContract(cmd.Prompt, instructions+string(raw))
}

// Resolve each named Actions workflow on the new head, keeping its run link.
// Only the latest matching PR run can satisfy a condition.
func (d *dispatcher) changeChecks(ctx context.Context, c *operatorChange, head string, entered time.Time) ([]string, error) {
	root := "/repos/" + c.Repo
	var links []string
	for _, workflow := range c.Workflows {
		file := ".github/workflows/" + workflow
		var base, revision struct{ SHA string }
		// Use the current default branch as the trusted workflow definition.
		if err := d.github(ctx, root+"/contents/"+file, &base); err != nil {
			return nil, changeCheckError(workflow, err)
		}
		if err := d.github(ctx, root+"/contents/"+file+"?ref="+head, &revision); err != nil {
			return nil, changeCheckError(workflow, err)
		}
		if base.SHA == "" || base.SHA != revision.SHA {
			return nil, evidenceHold("Required workflow differs from its approved definition: " + workflow)
		}
		run, err := d.latestPRRun(ctx, c.Repo, c.PR, head, workflow)
		if err != nil {
			return nil, changeCheckError(workflow, err)
		}
		if run == nil {
			if !entered.IsZero() && time.Since(entered) < d.unclaimed {
				return nil, blocked("waiting for GitHub to index %s", workflow)
			}
			return nil, evidenceHold("No matching PR run of " + workflow + " on " + head)
		}
		link := run.link(c.Repo)
		if run.Status != "completed" && !entered.IsZero() {
			return nil, blocked("waiting for required workflow: %s", link)
		}
		if run.Status != "completed" || run.Conclusion != "success" {
			return nil, evidenceHold("Required workflow has not passed: " + link)
		}
		links = append(links, link)
	}
	return links, nil
}

func changeCheckError(workflow string, err error) error {
	var status *httpStatusError
	if errors.As(err, &status) && status.Code == http.StatusNotFound {
		return evidenceHold("Required workflow unavailable: " + workflow)
	}
	return err
}
