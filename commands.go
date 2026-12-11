package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ChristopherScot/kaneo-dispatcher/internal/protocol"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const commandMap = "kaneo-commands"

// Operators add the annotation to close admission and remove it to reopen.
// Its presence on the command store fences new reservations with the same
// resourceVersion as the command, even across replicas and conflict retries.
const pauseAnnotation = "kaneo.home/dispatch-paused"

func dispatchPaused(cm *corev1.ConfigMap) bool {
	_, paused := cm.Annotations[pauseAnnotation]
	return paused
}

type workerCommand struct {
	BaseSync            *baseSync          `json:"baseSync,omitempty"`
	Change              *operatorChange    `json:"change,omitempty"`
	Verification        *verification      `json:"verification,omitempty"`
	ResumeDependency    string             `json:"resumeDependency,omitempty"`
	Handoff             *dependencyHandoff `json:"handoff,omitempty"`
	ReviewProfile       string             `json:"reviewProfile,omitempty"`
	ReviewProfileDigest string             `json:"reviewProfileDigest,omitempty"`
	Project             string             `json:"project,omitempty"`
	Flow                string             `json:"flow,omitempty"`
	FlowVersion         int                `json:"flowVersion,omitempty"`
	Prompt              *commandPrompt     `json:"prompt,omitempty"`
	MergePR             int                `json:"mergePR,omitempty"`
	MergeSHA            string             `json:"mergeSHA,omitempty"`
	ID                  string             `json:"id"`
	Repo                string             `json:"repo"`
	// Backend is where this attempt was launched: "job" for a worker Job,
	// "session" for a session pod. Records from before the field existed,
	// and records an older dispatcher rewrote during a rollout, carry none in
	// the store; readCommand reads those as session attempts, the direction
	// that probes a pod rather than skipping it (settleJob says why that is
	// safe for a Job attempt too), so a loaded record always names its
	// backend.
	Backend   string    `json:"backend,omitempty"`
	Stage     string    `json:"stage"`
	Phase     string    `json:"phase"`
	Column    string    `json:"column"`
	Visit     time.Time `json:"visit"`
	IssuedAt  time.Time `json:"issuedAt"`
	StartedAt time.Time `json:"startedAt"`
	Outcome   string    `json:"outcome,omitempty"`
}

func (d *dispatcher) commandStore(ctx context.Context) (*corev1.ConfigMap, error) {
	return loadStateMap(ctx, d.stateMaps, commandMap)
}

// lastCommand is the card's latest command record, or nil if it has none.
func (d *dispatcher) lastCommand(ctx context.Context, id string) (*workerCommand, error) {
	cm, err := d.commandStore(ctx)
	if err != nil {
		return nil, err
	}
	return readCommand(cm, id)
}

// The command store holds two kinds of key besides bare task-id command
// records. This is the one place that layout is written down. Every
// dispatcher version reads this store, so a new kind of key belongs in its
// own ConfigMap, as daily promotion's do.
const (
	movePrefix     = "move."     // a ticket move's one-shot intent
	revertedPrefix = "reverted." // evidence that a merge was reverted
)

func moveKey(id string) string { return movePrefix + id }

// readMove is the card's last claimed move, or the zero move if none was.
func readMove(cm *corev1.ConfigMap, id string) (workflowMove, error) {
	var move workflowMove
	raw := cm.Data[moveKey(id)]
	if raw == "" {
		return move, nil
	}
	if err := json.Unmarshal([]byte(raw), &move); err != nil {
		return workflowMove{}, fmt.Errorf("%s: %w", moveKey(id), err)
	}
	return move, nil
}

// unresolvedFrom is true when this claimed move left column during the visit
// the card is still on: the card never arrived, so the claim's outcome is
// unknown and the card cannot be moved again until an operator recovers it
// (see the README).
func (m workflowMove) unresolvedFrom(column string, visit time.Time) bool {
	return m.From == column && m.Visit.Equal(visit)
}

// isCommandRecord is true for keys holding a workerCommand.
func isCommandRecord(key string) bool {
	return !strings.HasPrefix(key, movePrefix) && !strings.HasPrefix(key, revertedPrefix)
}

func readCommand(cm *corev1.ConfigMap, id string) (*workerCommand, error) {
	raw := cm.Data[id]
	if raw == "" {
		return nil, nil
	}
	var command workerCommand
	if err := json.Unmarshal([]byte(raw), &command); err != nil {
		return nil, err
	}
	if command.ID == "" || command.Stage == "" || command.Phase == "" {
		return nil, fmt.Errorf("invalid command for %s", id)
	}
	switch command.Backend {
	case "":
		command.Backend = sessionBackend // see the field
	case sessionBackend, jobBackend:
	default:
		// Written by a dispatcher newer than this one. Nothing here knows how
		// to settle such an attempt, so nothing here may replace it: the
		// record is refused like any invalid one, which fails its reports
		// and, through stageAvailable's scan of every record, every new
		// launch, until the dispatcher is rolled forward or the record
		// archived.
		return nil, fmt.Errorf("invalid command for %s: unknown backend %q", id, command.Backend)
	}
	return &command, nil
}

// issueCommand records one attempt at a stage for the given backend. The
// record is what a worker on either backend fetches its frozen prompt by,
// and what every later report is fenced against. It settles a previous Job
// attempt itself; the caller must already have probed the stage's session
// pod lock when the previous attempt was a session one, as runStage does.
func (d *projectDispatcher) issueCommand(ctx context.Context, id, repo, column string, st stage, work workState, backend string) (*workerCommand, error) {
	if err := d.requireRepository(repo); err != nil {
		return nil, err
	}
	if !d.flow.ticketFSM(column).Can(st.name() + "-started") {
		return nil, fmt.Errorf("stage cannot start in %s", column)
	}
	cm, err := d.commandStore(ctx)
	if err != nil {
		return nil, err
	}
	old, err := readCommand(cm, id)
	if err != nil {
		return nil, err
	}
	if old != nil && old.Phase != "finished" {
		if err := d.checkCommandScope(id, old); err != nil {
			return nil, err
		}
	}
	if old != nil && old.MergePR > 0 && old.Outcome != "merge-succeeded" && old.Outcome != "merge-reverted" {
		return nil, blocked("merge command requires verification or explicit recovery")
	}
	if old != nil && (old.Phase == dependencyPending || old.Phase == "starting" || old.Phase == "reporting") {
		return nil, blocked("command outcome uncertain; inspect and recover %s", id)
	}
	sameVisit := old != nil && old.Column == column && old.Visit.Equal(work.enteredAt)
	retryBase := sameVisit && old.Phase == basePending
	if sameVisit && old.Phase != "finished" && !retryBase {
		since, delay := old.IssuedAt, d.unclaimed
		if !old.StartedAt.IsZero() {
			since, delay = old.StartedAt, d.stale
		}
		if time.Since(since) < delay {
			return nil, errWorkStarted
		}
	}
	if old != nil && (old.Phase == "issued" || old.Phase == "running") {
		if err := d.settleJob(ctx, old); err != nil {
			return nil, err
		}
	}
	command := &workerCommand{Project: d.project, Flow: d.flow.name, FlowVersion: d.flow.version, ID: rand.Text(), Repo: repo, Backend: backend, Stage: st.name(), Phase: "issued", Column: column, Visit: work.enteredAt, IssuedAt: time.Now().UTC()}
	// Re-read the live repo and both revisions even for an interrupted redirect.
	// Reuse its identity for idempotent notes until the move has actually landed.
	if retryBase && old.Repo == repo {
		command.ID = old.ID
	}
	if old != nil && old.Project == d.project && old.Repo == repo && old.Column == column && old.Visit.Equal(work.enteredAt) {
		command.BaseSync = old.BaseSync
	}
	if command.Stage == "author" && old != nil && old.Visit.Equal(work.enteredAt) {
		if old.Phase == "finished" && old.Handoff != nil && old.Outcome == old.Stage+"-dependency" {
			command.ResumeDependency = old.Handoff.Request.Task
		} else if old.Outcome == "" || old.Outcome == "launch-rejected" {
			command.ResumeDependency = old.ResumeDependency
		}
	}
	command.Prompt, err = d.flow.snapshotPrompt(ctx, d, id, repo, command.Stage, command.ResumeDependency, old != nil && old.Change != nil, command.BaseSync)
	if err != nil {
		return nil, err
	}
	var stale *staleBase
	if command.Stage == "test" || command.Stage == "merge" {
		var p promptPayload
		if err := json.Unmarshal([]byte(command.Prompt.Payload), &p); err != nil {
			return nil, err
		}
		err := d.checkBase(ctx, repo, p.PR, p.BaseSHA, p.HeadSHA)
		if errors.As(err, &stale) {
			// Reserve the redirect before evidence binding. Workers cannot fetch or
			// start this command. Reconciliation can retry a refused board write.
			command.Phase = basePending
			if old != nil {
				command.Change = old.Change
				if old.Stage == "merge" || (old.Stage == "test" && old.Outcome == "test-succeeded") {
					command.Verification = old.Verification
				}
			}
		} else if err != nil {
			return nil, err
		}
	}
	var hold evidenceHold
	if command.Phase != basePending {
		if err = d.bindChange(ctx, command, old, cm, work); err == nil {
			err = d.bindVerification(ctx, command, old)
		}
		if err != nil && !errors.As(err, &hold) {
			return nil, err
		}
	}
	if command.Stage == "merge" {
		command.ReviewProfile, command.ReviewProfileDigest = d.review.name, d.review.digest
	}
	// Constructing the prompt and binding review evidence can take time.
	// Validate eligibility again before either reserving work or moving a
	// ticket whose evidence requires a hold.
	_, generation := d.kaneoLimit.state()
	currentBackend, err := d.stageBackend(ctx, id, repo)
	if err != nil {
		return nil, err
	}
	if currentBackend != backend {
		return nil, errCardChanged
	}
	task, err := d.workflowTask(ctx, id)
	if err != nil {
		return nil, err
	}
	latest, err := d.taskWork(ctx, id, st)
	if err != nil {
		return nil, err
	}
	if task.Status != column || !latest.enteredAt.Equal(work.enteredAt) {
		return nil, errCardChanged
	}
	if _, current := d.kaneoLimit.state(); current != generation {
		return nil, errKaneoObservationChanged
	}
	if hold != "" {
		return nil, d.holdVerification(ctx, id, column, work, command.Stage, string(hold))
	}
	if err := d.writeCommandRecord(ctx, cm, id, command, true); err != nil {
		return nil, err
	}
	if stale != nil {
		return nil, d.redirectBase(ctx, cm, command, id, stale)
	}
	return command, nil
}

func (d *dispatcher) rejectLaunch(ctx context.Context, id, commandID string) error {
	cm, err := d.commandStore(ctx)
	if err != nil {
		return err
	}
	command, err := readCommand(cm, id)
	if err != nil {
		return err
	}
	if command == nil || command.ID != commandID || command.Phase != "issued" {
		return nil
	}
	command.Phase, err = fsmEvent(ctx, newCommandFSM(command.Phase), "launch-rejected")
	if err != nil {
		return err
	}
	command.Outcome = "launch-rejected"
	if command.Prompt != nil {
		command.Prompt.Payload = ""
	}
	return d.saveCommandRecord(ctx, cm, id, command)
}

// A move is prepared from fresh board facts before its one-shot intent is
// claimed. No Kaneo reads (and therefore no rate-limit waits) separate that
// claim from PUT. An uncertain PUT is never replayed against the same visit.
type ticketMove struct {
	intent    workflowMove
	task      map[string]any
	attempted bool
}

func (d *projectDispatcher) prepareMove(ctx context.Context, id, column, event string, expectedVisit time.Time) (*ticketMove, error) {
	target, err := fsmEvent(ctx, d.flow.ticketFSM(column), event)
	if err != nil {
		return nil, err
	}
	var task map[string]any
	if err := d.kaneo(ctx, "/task/"+url.PathEscape(id), &task); err != nil {
		return nil, err
	}
	if task["id"] != id || task["projectId"] != d.project || task["status"] != column {
		return nil, errCardChanged
	}
	work, err := d.cardHistory(ctx, id)
	if err != nil {
		return nil, err
	}
	if !work.enteredAt.Equal(expectedVisit) {
		return nil, errCardChanged
	}
	for k, v := range task {
		if v == nil {
			delete(task, k)
		}
	}
	task["status"] = target
	return &ticketMove{intent: workflowMove{Task: id, From: column, To: target, Visit: expectedVisit}, task: task}, nil
}

func (d *projectDispatcher) applyMove(ctx context.Context, move *ticketMove, dry bool) (bool, error) {
	intent := move.intent
	if dry || intent.From == intent.To {
		return true, nil
	}
	cm, err := d.commandStore(ctx)
	if err != nil {
		return false, err
	}
	key := moveKey(intent.Task)
	previous, err := readMove(cm, intent.Task)
	if err != nil {
		return false, err
	}
	if previous.unresolvedFrom(intent.From, intent.Visit) {
		return false, blocked("previous move of %s has an uncertain outcome", intent.Task)
	}
	if err := d.saveCommandRecord(ctx, cm, key, &intent); err != nil {
		return false, err
	}
	move.attempted = true // conservatively retain both intents from here onward
	p := "/task/" + url.PathEscape(intent.Task)
	if err := d.kaneoRequest(ctx, http.MethodPut, p, move.task, nil); err != nil {
		var deferred *kaneoDeferredError
		if errors.As(err, &deferred) {
			// saveCommandRecord only restores this record if our claim still
			// owns it; unrelated ConfigMap writes may be safely rebased.
			if restoreErr := d.saveCommandRecord(ctx, cm, key, &previous); restoreErr != nil {
				return false, errors.Join(err, restoreErr)
			}
			move.attempted = false
		}
		return false, err
	}
	var updated struct {
		ProjectID string `json:"projectId"`
		Status    string `json:"status"`
	}
	if err := d.kaneo(ctx, p, &updated); err != nil {
		return false, err
	}
	if updated.ProjectID != d.project || updated.Status != intent.To {
		return false, fmt.Errorf("task update did not leave the card in %s", intent.To)
	}
	return true, nil
}

func (d *projectDispatcher) moveTicket(ctx context.Context, id, column, event string, expectedVisit time.Time, dry bool) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	_, generation := d.kaneoLimit.state()
	move, err := d.prepareMove(ctx, id, column, event, expectedVisit)
	if err != nil {
		return false, err
	}
	if _, current := d.kaneoLimit.state(); current != generation {
		return false, errKaneoObservationChanged
	}
	return d.applyMove(ctx, move, dry)
}

type workerReport = protocol.Report

func (d *dispatcher) workerEvent(w http.ResponseWriter, r *http.Request) {
	if !d.authorizedWorker(w, r) {
		return
	}
	var report workerReport
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&report); err != nil {
		http.Error(w, "invalid report", 400)
		return
	}
	if err := decoder.Decode(new(any)); err != io.EOF || report.Task == "" || report.Command == "" {
		http.Error(w, "invalid report", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
	defer cancel()
	if err := d.acceptReport(ctx, report); err != nil {
		reason := d.reportRefusal(err)
		slog.Warn("worker report refused", "task", d.reportID(report.Task), "command", d.reportID(report.Command), "event", d.reportID(report.Event), "reason", reason)
		http.Error(w, reason, http.StatusConflict)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"version": 1, "task": report.Task, "command": report.Command, "event": report.Event, "accepted": true})
	if strings.HasSuffix(report.Event, "-dependency") || strings.HasSuffix(report.Event, "-succeeded") || strings.HasSuffix(report.Event, "-failed") || report.Event == "merge-reverted" {
		// A status webhook may have arrived while the command was reporting.
		// Once its acknowledgment is durable, explicitly deliver the handoff.
		d.detach(r, func(ctx context.Context) { d.runSweep(ctx, false) })
	}
}

func (d *dispatcher) reportID(value string) string {
	if !changeID.MatchString(value) {
		return "[invalid]"
	}
	return d.redactReport(value)
}

// Admission errors can echo a rejected ConfigMap, including frozen prompts.
func (d *dispatcher) reportRefusal(err error) string {
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		return fmt.Sprintf("command store: %s (%d)", status.Status().Reason, status.Status().Code)
	}
	return d.redactReport(err.Error())
}

func (d *dispatcher) redactReport(reason string) string {
	for _, key := range []string{d.apiKey, d.ghToken, string(d.secret)} {
		if key != "" {
			reason = strings.ReplaceAll(reason, key, "[redacted]")
		}
	}
	return reason
}

func (d *dispatcher) acceptReport(ctx context.Context, report workerReport) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		cm, err := d.commandStore(ctx)
		if err != nil {
			return err
		}
		command, err := readCommand(cm, report.Task)
		if err != nil {
			return err
		}
		if command == nil || command.ID != report.Command {
			return blocked("unknown or superseded command")
		}
		legacy := command.Project == ""
		scope, err := d.commandScope(report.Task, command)
		if err != nil {
			return err
		}
		// A lost HTTP response can be retried after a sweep or the original
		// request committed the terminal record. Acknowledge only that receipt.
		if report.Event == "merge-succeeded" && command.Stage == "merge" {
			if command.mergeFinished(report.Command) {
				return nil
			}
			if command.Phase == "reporting" {
				return scope.finishReportedMerge(ctx, cm, report.Task, command)
			}
		}
		err = scope.acceptReportAttempt(ctx, report, cm, command, legacy)
		if !errors.Is(err, errKaneoObservationChanged) && !apierrors.IsConflict(err) {
			return err
		}
	}
}

func (d *projectDispatcher) acceptReportAttempt(ctx context.Context, report workerReport, cm *corev1.ConfigMap, command *workerCommand, legacy bool) error {
	_, generation := d.kaneoLimit.state()
	// Preserve recovered identity before a terminal report clears the prompt.
	// The command-store CAS guards this exact snapshot against replacement.
	if legacy {
		if err := d.saveCommandRecord(ctx, cm, report.Task, command); err != nil {
			return err
		}
	}
	if command.Handoff != nil && report.Event == command.Stage+"-dependency" && report.Dependency != nil && command.Handoff.matches(*report.Dependency) {
		return nil // receipt survived an interrupted acknowledgment
	}
	if report.Event != "note" && report.Event != "link" && !strings.HasPrefix(report.Event, command.Stage+"-") {
		return blocked("event does not belong to commanded stage")
	}
	if strings.HasSuffix(report.Event, "-started") {
		if err := d.requireRepository(command.Repo); err != nil {
			return err
		}
	}
	task, err := d.workflowTask(ctx, report.Task)
	if err != nil {
		return err
	}
	work, err := d.cardHistory(ctx, report.Task)
	if err != nil {
		return err
	}
	if task.Status != command.Column || !work.enteredAt.Equal(command.Visit) {
		return errCardChanged
	}
	repo, ok, err := d.repoForTask(ctx, report.Task)
	if err != nil {
		return err
	}
	if !ok || repo != command.Repo {
		return blocked("command repository changed")
	}
	// Recording an actual compensation must not depend on a subsequently
	// edited parent plan. Other outcomes must still pass the live plan.
	if report.Event != command.Stage+"-dependency" && report.Event != "merge-reverted" && report.Event != "merge-authorize-revert" && report.Event != "note" && report.Event != "link" {
		if err := d.workflowGate(ctx, report.Task); err != nil {
			return err
		}
	}
	if _, current := d.kaneoLimit.state(); current != generation {
		return errKaneoObservationChanged
	}
	if report.Event == command.Stage+"-dependency" {
		return d.acceptDependency(ctx, cm, command, report)
	}
	if (report.Event == "test-succeeded" || report.Event == "merge-authorize") && command.Verification != nil {
		if e := command.Verification.Evidence; e != nil && e.failed() {
			return d.refuseVerdict(ctx, command, report, "A required check failed on the tested revision: "+e.RunURL, true)
		}
	}
	switch report.Event {
	case "note", "link":
		if command.Phase != "running" && command.Phase != "finished" {
			return blocked("command has not started")
		}
		return d.workerArtifact(ctx, report)
	case "merge-authorize", "merge-authorize-revert":
		if report.Event == "merge-authorize" && command.Verification != nil {
			var current promptTask
			if err := d.kaneo(ctx, "/task/"+url.PathEscape(report.Task), &current); err != nil {
				return err
			}
			v := command.Verification
			if v.Repo != command.Repo || v.PR != report.PR || v.Head != report.SHA {
				return d.refuseVerdict(ctx, command, report, "Reported PR or head differs from the tested revision. Return to In Review.", false)
			}
			if v.Criteria != criteriaHash(current) {
				return d.refuseVerdict(ctx, command, report, "Ticket criteria changed during review. Return to In Review to test the revised scope.", false)
			}
		}
		if report.Event == "merge-authorize" && command.Change != nil {
			if command.MergePR != 0 {
				return blocked("merge was already authorized; reconcile the recorded outcome")
			}
			if !command.Change.Merge {
				return d.refuseVerdict(ctx, command, report, "The panel passed. The operator requested review of the revised PR before merge.", false)
			}
			if _, err := d.changeChecks(ctx, command.Change, report.SHA, time.Time{}); err != nil {
				var hold evidenceHold
				if errors.As(err, &hold) {
					return d.refuseVerdict(ctx, command, report, string(hold), false)
				}
				return err
			}
		}
		err := d.authorizeGitHub(ctx, cm, report, command)
		var stale *staleBase
		if errors.As(err, &stale) && command.MergePR == 0 {
			return d.redirectBase(ctx, cm, command, report.Task, stale)
		}
		return err
	}
	if report.Event == "merge-reverted" {
		if command.Phase != "running" {
			return blocked("only the running merge command may compensate")
		}
		if err := d.recordRevert(ctx, cm, report, command); err != nil {
			return err
		}
	}
	// An author event must come from an execution contract, never an
	// inference that a branch or PR means the work is already complete.
	// Check completion too: an older shortcut may already be running.
	if report.Event == "author-started" || report.Event == "author-succeeded" {
		var payload promptPayload
		if command.Prompt == nil || json.Unmarshal([]byte(command.Prompt.Payload), &payload) != nil || payload.Stage != "author" || payload.Mode != command.Prompt.Template {
			return blocked("missing or invalid author execution contract")
		}
		switch payload.Mode {
		case "author", "resume", "rework":
		case "blocked":
			if report.Event == "author-succeeded" {
				return blocked("blocked author command cannot report success")
			}
		default:
			return blocked("author command requires execution; await a replacement command")
		}
	}
	starting := report.Event == command.Stage+"-started"
	action := "report"
	if starting {
		if err := d.validatePromptStart(ctx, command, report.PromptDigest); err != nil {
			var stale *staleBase
			if errors.As(err, &stale) && command.Phase == "issued" {
				return d.redirectBase(ctx, cm, command, report.Task, stale)
			}
			return err
		}
		if c := command.Change; c != nil {
			var p promptPayload
			if err := json.Unmarshal([]byte(command.Prompt.Payload), &p); err != nil {
				return err
			}
			link := fmt.Sprintf("https://github.com/%s/pull/%d/checks?sha=%s", c.Repo, c.PR, p.HeadSHA)
			if e := command.Verification; e != nil && e.Evidence != nil {
				link = e.Evidence.RunURL
			}
			if len(c.RunLinks) > 0 {
				link = strings.Join(command.Change.RunLinks, " ")
			}
			if err := d.verificationNote(ctx, report.Task, fmt.Sprintf("Operator change %s started (command %s). Revision %s. Checks: %s", command.Stage, command.ID, p.HeadSHA, link), false); err != nil {
				return err
			}
		}
		action = "start"
	}

	return d.transitionReport(ctx, cm, command, report, action, generation, nil)
}

func (d *projectDispatcher) transitionReport(ctx context.Context, cm *corev1.ConfigMap, command *workerCommand, report workerReport, action string, generation uint64, repaired *baseSync) error {
	phase, err := fsmEvent(ctx, newCommandFSM(command.Phase), action)
	if err != nil {
		return err
	}
	if report.Event == "merge-succeeded" {
		merged, err := d.readWorkflow().mergedWork(ctx, report.Task)
		if err != nil {
			return err
		}
		if !command.matchesMerge(merged) {
			return blocked("no qualifying commanded merge")
		}
	}
	prepared, err := d.prepareMove(ctx, report.Task, command.Column, report.Event, command.Visit)
	if err != nil {
		return err
	}
	if _, current := d.kaneoLimit.state(); current != generation {
		return errKaneoObservationChanged
	}
	if report.Event == "merge-succeeded" {
		prepared.intent.MergeCommand = command.ID
	}
	previous := *command
	command.Phase = phase
	if err := d.saveCommandRecord(ctx, cm, report.Task, command); err != nil {
		return err
	}
	changed, err := d.applyMove(ctx, prepared, false)
	if err != nil {
		if !prepared.attempted {
			if restoreErr := d.saveCommandRecord(ctx, cm, report.Task, &previous); restoreErr != nil {
				return errors.Join(err, restoreErr)
			}
		}
		return err
	}
	if !changed {
		return errCardChanged
	}
	// Reload after the move intent's CAS. Another writer must never be silently
	// overwritten; only this command's claim may be acknowledged.
	cm, err = d.commandStore(ctx)
	if err != nil {
		return err
	}
	current, err := readCommand(cm, report.Task)
	if err != nil {
		return err
	}
	if current != nil && current.ID == command.ID && report.Event == "merge-succeeded" {
		if current.mergeFinished(report.Command) {
			return nil // A concurrent sweep acknowledged this report.
		}
		return d.finishReportedMerge(ctx, cm, report.Task, current)
	}
	if current == nil || current.ID != command.ID || current.Phase != phase {
		return blocked("command changed during report")
	}
	task, err := d.workflowTask(ctx, report.Task)
	if err != nil {
		return err
	}
	work, err := d.cardHistory(ctx, report.Task)
	if err != nil {
		return err
	}
	target := prepared.intent.To
	if task.Status != target {
		return errCardChanged
	}
	if target == command.Column && !work.enteredAt.Equal(command.Visit) {
		return errCardChanged
	}
	if target != command.Column && !work.enteredAt.After(command.Visit) {
		return blocked("status activity not yet observed; command held")
	}
	command.Column, command.Visit = task.Status, work.enteredAt
	if action == "start" {
		action = "started"
		command.StartedAt = time.Now().UTC()
	} else {
		action = "reported"
		command.Outcome = report.Event
		switch report.Event {
		case "base-sync-needed":
			command.BaseSync = repaired
		case "author-succeeded", "test-succeeded":
		default:
			command.BaseSync = nil
		}
		if command.Prompt != nil {
			command.Prompt.Payload = ""
		}
	}
	command.Phase, err = fsmEvent(ctx, newCommandFSM(phase), action)
	if err != nil {
		return err
	}
	return d.saveCommandRecord(ctx, cm, report.Task, command)
}

func (command *workerCommand) mergeFinished(id string) bool {
	return command != nil && command.ID == id && command.Stage == "merge" && command.Phase == "finished" && command.Outcome == "merge-succeeded"
}

func (command *workerCommand) matchesMerge(pr *pullRequest) bool {
	return pr != nil && command.MergePR > 0 && command.MergeSHA != "" &&
		pr.Number == command.MergePR && pr.Head.SHA == command.MergeSHA && strings.EqualFold(pr.Head.Repo.FullName, command.Repo)
}

// finishReportedMerge acknowledges an already applied move. It never writes
// to Kaneo or GitHub. The bound move proves the worker reported successful
// post-merge CI; a merged PR on its own cannot supply that evidence.
func (d *projectDispatcher) finishReportedMerge(ctx context.Context, cm *corev1.ConfigMap, id string, cmd *workerCommand) error {
	if err := d.checkCommandScope(id, cmd); err != nil {
		return err
	}
	move, err := readMove(cm, id)
	if err != nil {
		return err
	}
	if cmd.Stage != "merge" || cmd.Phase != "reporting" || cmd.Column != "mergeable" ||
		move.MergeCommand != cmd.ID || move.Task != id || move.From != cmd.Column || move.To != "done" || !move.Visit.Equal(cmd.Visit) {
		return blocked("no matching merge completion intent")
	}
	_, generation := d.kaneoLimit.state()
	pr, err := d.readWorkflow().mergedWork(ctx, id)
	if err != nil {
		return err
	}
	if !cmd.matchesMerge(pr) {
		return blocked("no qualifying commanded merge")
	}
	task, err := d.workflowTask(ctx, id)
	if err != nil {
		return err
	}
	history, err := d.cardHistory(ctx, id)
	if err != nil {
		return err
	}
	if task.Status != move.To || history.from != move.From || history.to != move.To ||
		!history.previousVisit.Equal(move.Visit) || !history.enteredAt.After(move.Visit) {
		return blocked("matching Done activity not observed; command held")
	}
	if _, current := d.kaneoLimit.state(); current != generation {
		return errKaneoObservationChanged
	}
	cmd.Phase, err = fsmEvent(ctx, newCommandFSM(cmd.Phase), "reported")
	if err != nil {
		return err
	}
	cmd.Outcome, cmd.Column, cmd.Visit = "merge-succeeded", move.To, history.enteredAt
	cmd.BaseSync = nil
	if cmd.Prompt != nil {
		cmd.Prompt.Payload = ""
	}
	err = d.saveCommandRecord(ctx, cm, id, cmd, moveKey(id), revertedPrefix+id)
	if err != nil {
		// The worker and a sweep can verify concurrently, or an update can
		// commit before its reply is lost. Only this terminal receipt is an ACK.
		stored, readErr := d.lastCommand(ctx, id)
		if readErr == nil && stored.mergeFinished(cmd.ID) {
			return nil
		}
	}
	return err
}

// commandWork supplements old activity receipts during rollout. The stored
// start belongs to exactly one column visit; moving away and back invalidates it.
func (d *projectDispatcher) commandWork(ctx context.Context, id string, st stage, work workState) (workState, error) {
	cm, err := d.commandStore(ctx)
	if err != nil {
		return work, err
	}
	command, err := readCommand(cm, id)
	if err != nil {
		return work, err
	}
	if command != nil && command.Phase != "finished" {
		if err := d.checkCommandScope(id, command); err != nil {
			return work, err
		}
	}
	if command != nil && command.Phase == "running" && command.Stage == st.name() && command.Visit.Equal(work.enteredAt) && command.StartedAt.After(work.startedAt) {
		work.startedAt = command.StartedAt
	}
	return work, nil
}

// Notes and links are command-scoped reports; workers never call Kaneo writes.
func (d *dispatcher) workerArtifact(ctx context.Context, report workerReport) error {
	p := "/comment/" + url.PathEscape(report.Task)
	if report.NoteKind != "" && (report.Event != "note" || report.NoteKind != "rework") {
		return fmt.Errorf("unsupported note kind")
	}
	message := report.Message
	if report.NoteKind == "rework" {
		message = reworkHeadline + ": " + message
	}
	body := map[string]string{"content": message}
	if report.Event == "link" {
		if report.URL == "" || !strings.HasPrefix(report.URL, "https://github.com/") {
			return fmt.Errorf("invalid PR URL")
		}
		p = "/external-link/task/" + url.PathEscape(report.Task)
		var existing []struct {
			URL string `json:"url"`
		}
		if err := d.kaneo(ctx, p, &existing); err != nil {
			return err
		}
		for _, link := range existing {
			if link.URL == report.URL {
				return nil
			}
		}
		body = map[string]string{"url": report.URL, "title": report.Title}
	} else if report.Message == "" {
		return fmt.Errorf("empty note")
	}
	return d.kaneoRequest(ctx, http.MethodPost, p, body, nil)
}

func (d *dispatcher) authorizeGitHub(ctx context.Context, cm *corev1.ConfigMap, report workerReport, command *workerCommand) error {
	if err := d.requireRepository(command.Repo); err != nil {
		return err
	}
	if report.Event == "merge-authorize" && command.Phase != "running" {
		return blocked("merge command is not running")
	}
	if report.Event == "merge-authorize-revert" && command.Phase != "running" {
		return blocked("merge command is not running")
	}
	pr, err := d.taskPullRequest(ctx, command.Repo, report.Task)
	if err != nil {
		return err
	}
	if pr == nil || report.PR <= 0 || pr.Number != report.PR || report.SHA == "" || pr.Head.SHA != report.SHA {
		if report.Event == "merge-authorize" && command.Verification != nil && command.MergePR == 0 {
			return d.refuseVerdict(ctx, command, report, "GitHub's PR or head changed during review. Return to In Review for a fresh test.", false)
		}
		return blocked("PR or reviewed head changed")
	}
	repository, err := d.ownedRepository(ctx, command.Repo)
	if err != nil {
		return err
	}
	if repository.DefaultBranch == "" || pr.Base.Ref != repository.DefaultBranch || !strings.EqualFold(pr.Base.Repo.FullName, command.Repo) {
		return blocked("PR does not target the repository default branch")
	}
	if report.Event == "merge-authorize" && pr.MergedAt != nil {
		return blocked("PR already merged")
	}
	if report.Event == "merge-authorize-revert" && pr.MergedAt == nil {
		return blocked("PR was not merged")
	}
	if report.Event == "merge-authorize-revert" {
		// Persist uncertainty BEFORE the irreversible revert. A lost outcome
		// can never let the original merged PR satisfy completion again.
		if command.MergePR != pr.Number || command.MergeSHA != report.SHA {
			return blocked("merge was not authorized by this command")
		}
		return d.saveCommandRecord(ctx, cm, revertedPrefix+report.Task, pr.Number, report.Task)
	}
	base, err := d.branchSHA(ctx, command.Repo, repository.DefaultBranch)
	if err != nil {
		return err
	}
	if err := d.checkBase(ctx, command.Repo, pr.Number, base, report.SHA); err != nil {
		return err
	}
	command.MergePR, command.MergeSHA = pr.Number, report.SHA
	return d.saveCommandRecord(ctx, cm, report.Task, command)
}

// The merged original must cease satisfying reconciliation and dependencies.
// This evidence is separate from commands so issuing another command retains it.
func (d *dispatcher) recordRevert(ctx context.Context, cm *corev1.ConfigMap, report workerReport, command *workerCommand) error {
	original, err := d.taskPullRequest(ctx, command.Repo, report.Task)
	if err != nil {
		return err
	}
	if original == nil || original.MergedAt == nil || report.RevertPR <= 0 {
		return blocked("missing original/revert merge")
	}
	var revert pullRequest
	if err := d.github(ctx, fmt.Sprintf("/repos/%s/pulls/%d", command.Repo, report.RevertPR), &revert); err != nil {
		return err
	}
	if revert.Number != report.RevertPR || revert.MergedAt == nil || revert.Base.Ref != original.Base.Ref || !strings.EqualFold(revert.Base.Repo.FullName, command.Repo) || !strings.HasPrefix(revert.Body, fmt.Sprintf("Reverts #%d.", original.Number)) {
		return blocked("revert is not a merged correction of this PR")
	}
	return d.saveCommandRecord(ctx, cm, revertedPrefix+report.Task, original.Number, report.Task)
}

// Retry metadata conflicts caused by other cards, never side effects. A change
// to this key is a competing command and must be re-evaluated by its caller.
func (d *dispatcher) saveCommandRecord(ctx context.Context, cm *corev1.ConfigMap, key string, value any, guards ...string) error {
	return d.writeCommandRecord(ctx, cm, key, value, false, guards...)
}

func (d *dispatcher) writeCommandRecord(ctx context.Context, cm *corev1.ConfigMap, key string, value any, admitting bool, guards ...string) error {
	expected := map[string]string{key: cm.Data[key]}
	for _, guard := range guards {
		expected[guard] = cm.Data[guard]
	}
	original := cm
	for attempt := 0; attempt < 5; attempt++ {
		if admitting && dispatchPaused(cm) {
			return blocked("dispatch paused")
		}
		if command, ok := value.(*workerCommand); ok && command.Phase == "issued" {
			if err := d.stageAvailable(ctx, cm, key, command.Stage, command.Backend); err != nil {
				return err
			}
		}
		encoded, err := json.Marshal(value)
		if err != nil {
			return err
		}
		size := len(key) + len(encoded)
		priorSize := 0
		for existing, raw := range cm.Data {
			priorSize += len(existing) + len(raw)
			if existing != key {
				size += len(existing) + len(raw)
			}
		}
		limit := commandMetadataBudget
		if command, ok := value.(*workerCommand); ok && (command.Phase == "issued" || command.Phase == basePending) && command.Prompt != nil && command.Prompt.Payload != "" {
			limit = commandStoreBudget
		}
		if size > limit && size >= priorSize {
			return blocked("command store exceeds safe budget; archive finished records")
		}
		copy := cm.DeepCopy()
		err = saveState(ctx, d.stateMaps, copy, key, value)
		if err == nil {
			*original = *copy
			return nil
		}
		if !apierrors.IsConflict(err) && !apierrors.IsAlreadyExists(err) {
			return err
		}
		fresh, err := d.commandStore(ctx)
		if err != nil {
			return err
		}
		for guard, raw := range expected {
			if fresh.Data[guard] != raw {
				return blocked("command record changed")
			}
		}
		cm = fresh
	}
	return blocked("command store remained busy")
}

func (d *projectDispatcher) mergeVerified(ctx context.Context, id string, pr int) (bool, error) {
	cm, err := d.commandStore(ctx)
	if err != nil {
		return false, err
	}
	command, err := readCommand(cm, id)
	if err != nil {
		return false, err
	}
	// Cleared pre-upgrade records remain historical evidence; identified records
	// must belong to this exact scope, even after completion.
	if command != nil && (command.Project != "" || command.Flow != "" || command.FlowVersion != 0 || command.Phase != "finished") {
		if err := d.checkCommandScope(id, command); err != nil {
			return false, err
		}
	}
	return command == nil || command.MergePR != pr || command.Outcome == "merge-succeeded", nil
}

func (d *dispatcher) authorizedWorker(w http.ResponseWriter, r *http.Request) bool {
	if d.apiKey == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+d.apiKey)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return false
	}
	return true
}
