package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"
)

// Compare the complete typed Job so comment edits can land independently.
func TestWorkerJobTemplateMatchesHomelab(t *testing.T) {
	upstream, err := os.ReadFile(homelabPath(t, "claude-pods/worker/job.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var want batchv1.Job
	if err := yaml.UnmarshalStrict(upstream, &want); err != nil {
		t.Fatal(err)
	}
	got, err := parseWorkerJob()
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(&want, got); diff != "" {
		t.Fatalf("embedded worker Job differs from homelab (-want +got):\n%s", diff)
	}
}

// The dispatcher and homelab's run-job.sh fill the same template by the same
// rule, so one name finds a Job from either launcher and the log collector
// selects both alike. The rule lives in both repositories; this holds the
// two copies equal, as the test above holds the template. run-job.sh
// --render needs bash and yq, which CI's runner has.
func TestRenderMatchesRunJobScript(t *testing.T) {
	script := homelabPath(t, "claude-pods/worker/run-job.sh")
	for _, tool := range []string{"bash", "yq"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("run-job.sh --render needs %s", tool)
		}
	}
	command := &workerCommand{ID: "ABC234", Repo: "TestOwner/testrepo", Stage: "author"}
	out, err := exec.CommandContext(t.Context(), "bash", script, "--render", testImage, command.Stage, "t1", command.Repo, command.ID).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			err = fmt.Errorf("%w: %s", err, exit.Stderr)
		}
		t.Fatalf("run-job.sh --render: %v", err)
	}
	var want batchv1.Job
	if err := yaml.UnmarshalStrict(out, &want); err != nil {
		t.Fatalf("run-job.sh rendered no Job: %v", err)
	}
	got := testLaunch(t, "t1").render(command)
	// The one agreed difference: the script names the namespace, the
	// dispatcher leaves it to its client.
	got.Namespace = want.Namespace
	if diff := cmp.Diff(&want, got); diff != "" {
		t.Errorf("render differs from run-job.sh --render (-want +got):\n%s", diff)
	}
}

// testLaunch is a prepared launch on the embedded template and the test
// image, as prepareJob returns one.
func testLaunch(t *testing.T, task string) jobLaunch {
	t.Helper()
	job, err := parseWorkerJob()
	if err != nil {
		t.Fatal(err)
	}
	return jobLaunch{task: task, image: testImage, job: job}
}

// What run-job.sh fills in, filled in the same way: the name, the labels on
// Job and pod, the repository annotation, the pinned image and the argv.
// Everything else is the template's, including the one-attempt shape.
func TestRenderedJobIsOneAttemptOfTheCommand(t *testing.T) {
	command := &workerCommand{ID: "ABC234", Repo: "TestOwner/testrepo", Stage: "author"}
	job := testLaunch(t, "t1").render(command)
	// No namespace: the dispatcher's namespaced client supplies its own,
	// which need not be the one the homelab template names.
	if job.Name != "kaneo-author-abc234" || job.Namespace != "" {
		t.Errorf("Job is %q/%s, want kaneo-author-abc234 with the namespace left to the client", job.Namespace, job.Name)
	}
	want := map[string]string{"app": "kaneo-worker", "kaneo/backend": "job", "kaneo/stage": "author", "kaneo/task": "t1", "kaneo/command": "ABC234"}
	for name, labels := range map[string]map[string]string{"Job": job.Labels, "pod": job.Spec.Template.Labels} {
		for k, v := range want {
			if labels[k] != v {
				t.Errorf("%s label %s = %q, want %q", name, k, labels[k], v)
			}
		}
	}
	if job.Annotations["kaneo/repo"] != "TestOwner/testrepo" {
		t.Errorf("annotations = %v, want kaneo/repo", job.Annotations)
	}
	spec := job.Spec.Template.Spec
	if len(spec.Containers) != 1 || spec.Containers[0].Image != testImage {
		t.Errorf("containers = %+v, want one worker on %s", spec.Containers, testImage)
	}
	if got := spec.Containers[0].Args; !slices.Equal(got, []string{"author", "t1", "TestOwner/testrepo", "ABC234"}) {
		t.Errorf("args = %q, want the worker's argv", got)
	}
	backend := ""
	for _, env := range spec.Containers[0].Env {
		if env.Name == "KANEO_WORKER_BACKEND" {
			backend = env.Value
		}
	}
	if backend != jobBackend {
		t.Errorf("KANEO_WORKER_BACKEND = %q, want %q", backend, jobBackend)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 || spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("backoffLimit=%v restartPolicy=%s, want one attempt per Job", job.Spec.BackoffLimit, spec.RestartPolicy)
	}
	for _, v := range spec.Volumes {
		if v.PersistentVolumeClaim != nil {
			t.Errorf("volume %s is a PVC; a worker Job owns nothing durable", v.Name)
		}
	}
}

// An attempt records the exact image it ran, so a mutable tag is refused,
// and a task that cannot be a label value is refused before any command is
// issued for it.
func TestJobIsNotPreparedOnAMutableTagOrAnUnlabelableTask(t *testing.T) {
	f := newFixture(t)
	if _, err := f.d.prepareJob(t.Context(), "t1"); err != nil {
		t.Fatalf("pinned image refused: %v", err)
	}
	if _, err := f.d.prepareJob(t.Context(), "not a label"); err == nil || !strings.Contains(err.Error(), "cannot label") {
		t.Errorf("prepareJob(%q) = %v, want an error saying it cannot label a Job", "not a label", err)
	}
	f.d.workerImage = func(context.Context) (string, error) { return "ghcr.io/test/claude-task:latest", nil }
	if _, err := f.d.prepareJob(t.Context(), "t1"); err == nil || !strings.Contains(err.Error(), "not digest-pinned") {
		t.Errorf("prepareJob on a bare tag = %v, want a refusal saying not digest-pinned", err)
	}
	f.d.workerImage = func(context.Context) (string, error) {
		return "", errors.New("deployments.apps \"claude-task-image-cache\" is forbidden")
	}
	if _, err := f.d.prepareJob(t.Context(), "t1"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Errorf("prepareJob with an unreadable image = %v, want the API server's forbidden error", err)
	}
}

// A record from before the field existed, or one an older dispatcher rewrote
// during a rollout, has no backend in the store and ran on a session pod.
func TestRecordWithoutABackendReadsAsASessionAttempt(t *testing.T) {
	f := newFixture(t)
	f.stale("to-do")
	legacy := commandFor(t, f, "to-do")
	legacy.Backend = ""
	f.saveRecord("t1", legacy)
	if cm, err := f.d.commandStore(t.Context()); err != nil || strings.Contains(cm.Data["t1"], "backend") {
		t.Fatalf("stored record = %s, %v; want one without a backend field", cm.Data["t1"], err)
	}
	command, err := f.d.lastCommand(t.Context(), "t1")
	if err != nil || command == nil || command.Backend != sessionBackend {
		t.Fatalf("lastCommand(t1) = %+v, %v; want a %s attempt", command, err, sessionBackend)
	}
	// A backend this dispatcher does not know was written by a newer one.
	// Nothing here knows how to settle that attempt, so the record is
	// refused rather than treated as either backend.
	legacy.Backend = "pool"
	f.saveRecord("t1", legacy)
	if command, err := f.d.lastCommand(t.Context(), "t1"); err == nil || !strings.Contains(err.Error(), "unknown backend") {
		t.Fatalf("lastCommand(t1) = %+v, %v; want a refusal naming the unknown backend", command, err)
	}
}

func TestJobFromEitherEntryPath(t *testing.T) {
	for _, entry := range []string{"webhook", "reconcile"} {
		t.Run(entry, func(t *testing.T) {
			f := newFixture(t)
			f.stale(authorColumn)
			if entry == "webhook" {
				f.signed("/", move("t1", "to-do"))
			} else {
				f.reconcile(false)
			}
			jobs := f.workerJobs()
			if len(jobs) != 1 {
				t.Fatalf("Jobs = %v, want exactly one", jobs)
			}
			command, err := f.d.lastCommand(t.Context(), "t1")
			if err != nil || command == nil {
				t.Fatalf("command = %+v, %v", command, err)
			}
			if command.Backend != jobBackend || command.Phase != "issued" {
				t.Errorf("command backend=%q phase=%q, want an issued job command", command.Backend, command.Phase)
			}
			if jobs[0].Name != jobName(command) || jobs[0].Labels["kaneo/command"] != command.ID || jobs[0].Labels["kaneo/task"] != "t1" {
				t.Errorf("Job %s %v does not carry command %s", jobs[0].Name, jobs[0].Labels, command.ID)
			}
			if jobs[0].Namespace != testNamespace {
				t.Errorf("Job landed in %q, want the client's namespace %s", jobs[0].Namespace, testNamespace)
			}
			f.wantLog("msg=start project=proj task=T-1 repo=TestOwner/testrepo backend=job job=" + jobs[0].Name)
			f.wantLog("msg=launched project=proj task=T-1 repo=TestOwner/testrepo backend=job job=" + jobs[0].Name)
			if got := reportTo(t, f, command, "author-started"); got != 200 {
				t.Fatalf("start from the Job: %d", got)
			}
		})
	}
}

// A started command posts one comment with a Grafana Explore link that
// selects the command's lines by the labels its Job carries, so the run
// can be watched from the card.
func TestStartNoteLinksTheCommandLogs(t *testing.T) {
	f := newFixture(t)
	var err error
	if f.d.workerLogs, err = newLokiExplore("https://grafana.example/", "loki-uid"); err != nil {
		t.Fatal(err)
	}
	f.stale(authorColumn)
	f.reconcile(false)
	command, err := f.d.lastCommand(t.Context(), "t1")
	if err != nil || command == nil {
		t.Fatalf("lastCommand(t1) = %+v, %v", command, err)
	}
	if got := reportTo(t, f, command, "author-started"); got != 200 {
		t.Fatalf("reportTo(author-started) = %d, want 200", got)
	}
	// The fixture seeds one empty comment; the start report's is the
	// one the stub recorded as posted.
	var notes []string
	for _, a := range f.kaneo.activity["t1"] {
		if a["type"] == "comment" && a["content"] != "" {
			notes = append(notes, a["content"])
		}
	}
	if len(notes) != 1 || len(f.kaneo.artifacts) != 1 {
		t.Fatalf("comments after the start report = %q (%d posted), want one", notes, len(f.kaneo.artifacts))
	}
	headline, rawLink, found := strings.Cut(notes[0], " Logs: ")
	if !found || headline != "Worker author started (command "+command.ID+")." || !strings.HasPrefix(rawLink, "https://grafana.example/explore?") {
		t.Fatalf("note = %q, want the start headline and an Explore link", notes[0])
	}
	link, err := url.Parse(rawLink)
	if err != nil {
		t.Fatalf("url.Parse(%q): %v", rawLink, err)
	}
	type pane struct {
		Datasource string
		Queries    []struct{ Expr string }
		Range      struct{ From, To string }
	}
	var panes map[string]pane
	if err := json.Unmarshal([]byte(link.Query().Get("panes")), &panes); err != nil {
		t.Fatalf("panes %q: %v", link.Query().Get("panes"), err)
	}
	want := pane{Datasource: "loki-uid", Queries: []struct{ Expr string }{{`{kaneo_backend="job", kaneo_stage="author"} | kaneo_command="` + command.ID + `"`}}}
	want.Range.From, want.Range.To = strconv.FormatInt(command.IssuedAt.UnixMilli(), 10), "now"
	if diff := cmp.Diff(map[string]pane{"a": want}, panes); diff != "" {
		t.Errorf("Explore panes mismatch (-want +got):\n%s", diff)
	}
	if link.Query().Get("schemaVersion") != "1" || link.Query().Get("orgId") != "1" {
		t.Errorf("query = %v, want Explore's schemaVersion and orgId", link.Query())
	}
}

// An operator change's start note keeps its revision and checks, and the
// log link follows it on the same comment; without a Grafana there is no
// link, and a plain start then has nothing to post.
func TestStartNoteKeepsOperatorChangeChecks(t *testing.T) {
	d := &dispatcher{}
	plain := &workerCommand{ID: "CMD", Stage: "test", IssuedAt: time.UnixMilli(1700000000000).UTC()}
	if note, err := d.startNote(plain); err != nil || note != "" {
		t.Errorf("startNote(plain, unconfigured) = %q, %v; want nothing", note, err)
	}
	change := *plain
	change.Change = &operatorChange{changeRequest: changeRequest{Repo: "o/r", PR: 7}}
	change.Prompt = &commandPrompt{Payload: `{"headSHA":"abc"}`}
	note, err := d.startNote(&change)
	if err != nil || note != "Operator change test started (command CMD). Revision abc. Checks: https://github.com/o/r/pull/7/checks?sha=abc" {
		t.Errorf("startNote(change, unconfigured) = %q, %v", note, err)
	}
	d.workerLogs = lokiExplore{grafanaURL: "https://grafana.example", datasource: "loki-uid"}
	withLink, err := d.startNote(&change)
	if err != nil {
		t.Fatalf("startNote(change, configured): %v", err)
	}
	headline, link, found := strings.Cut(withLink, " Logs: ")
	if !found || headline != note {
		t.Errorf("startNote(change, configured) = %q, want %q followed by the log link", withLink, note)
	}
	if want := d.workerLogs.commandURL(&change); link != want {
		t.Errorf("log link = %q, want %q", link, want)
	}
}

// Without a Grafana to link, a plain start posts nothing; one of the two
// settings without the other is refused rather than posting a broken link.
func TestWorkerLogsSettingsComeTogether(t *testing.T) {
	unset, err := newLokiExplore("", "")
	if err != nil || unset != (lokiExplore{}) {
		t.Errorf("newLokiExplore(\"\", \"\") = %+v, %v; want the zero value and no error", unset, err)
	}
	for _, half := range []struct{ grafanaURL, datasource string }{{grafanaURL: "https://grafana.example"}, {datasource: "loki-uid"}} {
		if _, err := newLokiExplore(half.grafanaURL, half.datasource); err == nil {
			t.Errorf("newLokiExplore(%q, %q) accepted half a configuration", half.grafanaURL, half.datasource)
		}
	}
	if got := unset.commandURL(&workerCommand{ID: "X", Stage: "author"}); got != "" {
		t.Errorf("unconfigured commandURL = %q, want none", got)
	}
}

// Two deliveries for one move, or a delivery and a sweep, must produce one
// Job and one command between them.
func TestDuplicateDeliveriesShareOneJob(t *testing.T) {
	f := newFixture(t)
	f.optIntoJobs()
	f.signed("/", move("t1", "to-do"))
	f.signed("/", move("t1", "to-do"))
	f.reconcile(false)
	if jobs := f.workerJobs(); len(jobs) != 1 {
		t.Fatalf("Jobs = %v, want exactly one", jobs)
	}
}

// A create whose response was lost has still created the Job. The next
// pass must find the issued command and its Job rather than start another.
func TestLostJobCreateResponseStartsNoSecondJob(t *testing.T) {
	f := newFixture(t)
	f.optIntoJobs()
	f.loseJobCreateReply()
	f.signed("/", move("t1", "to-do"))
	f.wantLog("reconcile error")
	f.wantLog("lost create response")
	jobs := f.workerJobs()
	if len(jobs) != 1 {
		t.Fatalf("Jobs after the lost reply = %v, want the one that was created", jobs)
	}
	command, err := f.d.lastCommand(t.Context(), "t1")
	if err != nil || command == nil || command.Phase != "issued" {
		t.Fatalf("command = %+v, %v; want it still issued", command, err)
	}
	f.signed("/", move("t1", "to-do"))
	f.reconcile(false)
	if got := f.workerJobs(); len(got) != 1 || got[0].Name != jobs[0].Name {
		t.Fatalf("Jobs after a retry = %v, want only %s", got, jobs[0].Name)
	}
	if got := reportTo(t, f, command, "author-started"); got != 200 {
		t.Fatalf("the Job's worker could not start its command: %d", got)
	}
}

// A Job that outlived its retry timer without starting is not replaced
// while it exists: its pod may still be pulling the image. Once it is gone,
// the next attempt is a new command and a new Job.
func TestUnstartedJobIsReplacedOnlyOnceItIsGone(t *testing.T) {
	f := newFixture(t)
	f.optIntoJobs()
	f.signed("/", move("t1", "to-do"))
	first, err := f.d.lastCommand(t.Context(), "t1")
	if err != nil || first == nil {
		t.Fatalf("lastCommand(t1) = %+v, %v; want the issued command", first, err)
	}
	first.IssuedAt = time.Now().Add(-time.Hour)
	f.saveRecord("t1", first)
	f.sweepSkips("is active")
	if jobs := f.workerJobs(); len(jobs) != 1 {
		t.Fatalf("Jobs = %v, want the pending one left alone", jobs)
	}
	if err := f.d.jobs.Delete(t.Context(), jobName(first), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	f.reconcile(false)
	next, err := f.d.lastCommand(t.Context(), "t1")
	if err != nil || next == nil || next.ID == first.ID {
		t.Fatalf("command after the Job was gone = %+v, %v; want a replacement", next, err)
	}
	if jobs := f.workerJobs(); len(jobs) != 1 || jobs[0].Name != jobName(next) {
		t.Fatalf("Jobs = %v, want only the replacement's", jobs)
	}
}

func TestUnfinishedLegacyAttemptPreventsReplacement(t *testing.T) {
	f := newFixture(t)
	f.enqueue("t1", authorColumn, "low", time.Now().Add(-5*time.Hour))
	old := commandFor(t, f, authorColumn)
	old.Backend = ""
	old.IssuedAt = time.Now().Add(-24 * time.Hour)
	f.saveRecord("t1", old)
	f.sweepSkips("legacy session command")
	f.enqueue("other", authorColumn, "urgent", time.Now().Add(-time.Hour))
	f.signed("/", move("other", authorColumn))
	f.wantNoLaunch()
	old.Phase = "finished"
	f.saveRecord("t1", old)
	f.reconcile(false)
	if tasks := f.launchedTasks(); !slices.Equal(tasks, []string{"other"}) {
		t.Fatalf("finished session receipt blocked new work: %v", tasks)
	}
}

// A card whose Job cannot be prepared issues nothing: the error is the
// sweep's, and no command waits out a retry timer for a Job that would
// never exist.
func TestUnpreparableJobIssuesNoCommand(t *testing.T) {
	f := newFixture(t)
	f.optIntoJobs()
	f.d.workerImage = func(context.Context) (string, error) { return "ghcr.io/test/claude-task:latest", nil }
	f.signed("/", move("t1", "to-do"))
	f.wantLog("not digest-pinned")
	command, err := f.d.lastCommand(t.Context(), "t1")
	if err != nil || command != nil {
		t.Fatalf("command = %+v, %v; want none", command, err)
	}
	if jobs := f.workerJobs(); len(jobs) != 0 {
		t.Errorf("Jobs = %v, want none", jobs)
	}
}

// A mislabelled card is held with its reason and does not stop the sweep.
func TestUnsupportedBackendHoldsTheCard(t *testing.T) {
	for _, label := range []string{"backend:session", "backend:pool"} {
		f := newFixture(t)
		f.kaneo.labels["t1"] = []string{"repo:testrepo", label}
		f.signed("/", move("t1", authorColumn))
		f.wantNoLaunch()
		f.wantLog("unsupported execution label")
	}
}

// Fixture helpers for the Job backend.

// optIntoJobs puts t1 in To Do with a repository and the Job label.
func (f *fixture) optIntoJobs() {
	f.t.Helper()
	f.stale("to-do")
	f.kaneo.labels["t1"] = []string{"repo:testrepo", "backend:" + jobBackend}
}

// sweepSkips runs one sweep and requires that it skipped a card for the
// given reason. reconcile returns its lines; only runSweep logs them.
func (f *fixture) sweepSkips(reason string) {
	f.t.Helper()
	s := f.reconcile(false)
	if !slices.ContainsFunc(s.skipped, func(line string) bool { return strings.Contains(line, reason) }) {
		f.t.Errorf("sweep skipped %q and errored %q, want a skip saying %q", s.skipped, s.errors, reason)
	}
}

// workerJobs is every Job in the fake cluster, in name order.
func (f *fixture) workerJobs() []batchv1.Job {
	f.t.Helper()
	list, err := f.d.jobs.List(f.t.Context(), metav1.ListOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	slices.SortFunc(list.Items, func(a, b batchv1.Job) int { return strings.Compare(a.Name, b.Name) })
	return list.Items
}

// loseJobCreateReply creates every Job and then answers with an error, as a
// request whose response never arrived.
func (f *fixture) loseJobCreateReply() {
	f.cluster.PrependReactor("create", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
		create := a.(k8stesting.CreateAction)
		// Created in the request's namespace, as the API server places an
		// object that names none.
		if err := f.cluster.Tracker().Create(batchv1.SchemeGroupVersion.WithResource("jobs"), create.GetObject(), create.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewTimeoutError("lost create response", 1)
	})
}

// holdJobDeletes plays the foreground deletion of a Job whose pod is still
// terminating: the Job is marked as being deleted and stays until
// finishJobDelete removes it, the way the API server holds it until its pod
// is gone. jobDeletes counts the requests.
func (f *fixture) holdJobDeletes() {
	f.cluster.PrependReactor("delete", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
		del := a.(k8stesting.DeleteAction)
		if opts := del.GetDeleteOptions(); opts.PropagationPolicy == nil || *opts.PropagationPolicy != metav1.DeletePropagationForeground {
			f.t.Errorf("Job %s deleted with propagation %v, want foreground so its pod is waited for", del.GetName(), opts.PropagationPolicy)
		}
		obj, err := f.cluster.Tracker().Get(batchv1.SchemeGroupVersion.WithResource("jobs"), del.GetNamespace(), del.GetName())
		if err != nil {
			return true, nil, err
		}
		job := obj.(*batchv1.Job).DeepCopy()
		now := metav1.Now()
		job.DeletionTimestamp = &now
		return true, nil, f.cluster.Tracker().Update(batchv1.SchemeGroupVersion.WithResource("jobs"), job, del.GetNamespace())
	})
}

func (f *fixture) jobDeletes() int {
	n := 0
	for _, a := range f.cluster.Actions() {
		if a.GetVerb() == "delete" && a.GetResource().Resource == "jobs" {
			n++
		}
	}
	return n
}

func (f *fixture) finishJobDelete(name string) {
	f.t.Helper()
	if err := f.cluster.Tracker().Delete(batchv1.SchemeGroupVersion.WithResource("jobs"), testNamespace, name); err != nil {
		f.t.Fatal(err)
	}
}

// Exercise the cutover barrier at the write, after all launch preflight has
// passed. The paused dispatcher must still accept an existing worker's result.
func TestPauseRacingReservationAllowsReportsAndResumesJobs(t *testing.T) {
	ctx := t.Context()
	f := newFixture(t)
	f.enqueue("t1", authorColumn, "high", time.Now().Add(-time.Hour))
	f.signed("/", move("t1", authorColumn))
	original, err := f.d.lastCommand(ctx, "t1")
	if err != nil || original == nil || original.Backend != jobBackend {
		t.Fatalf("initial command: %+v, %v", original, err)
	}
	if got := reportTo(t, f, original, "author-started"); got != 200 {
		t.Fatalf("start: %d", got)
	}
	store := f.d.stateMaps
	setPause := func(paused bool) {
		t.Helper()
		cm, err := store.Get(ctx, commandMap, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if paused {
			cm.Annotations = map[string]string{pauseAnnotation: "operator"}
		} else {
			delete(cm.Annotations, pauseAnnotation)
		}
		if _, err = store.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	// A different stage is free while the author is still running.
	f.enqueue("next", "in-review", "urgent", time.Now().Add(-time.Hour))
	raced := false
	f.d.stateMaps = commandStoreHook{store, func(cm *corev1.ConfigMap) error {
		if !raced && cm.Data["next"] != "" {
			raced = true
			setPause(true)
		}
		return nil // the real resourceVersion precondition now rejects this update
	}}
	f.reconcile(false)
	if !raced {
		t.Fatalf("reservation did not race pause: %s", f.log.String())
	}
	if got := reportTo(t, f, original, "author-succeeded"); got != 200 {
		t.Fatalf("paused worker completion: %d", got)
	}
	f.reconcile(false)
	after, err := f.d.lastCommand(ctx, "next")
	if err != nil || after != nil || len(f.launchedTasks()) != 1 {
		t.Fatalf("new work while paused: %+v, %v", after, err)
	}
	f.signed("/", move("next", "in-review"))
	if len(f.workerJobs()) != 1 {
		t.Fatal("webhook opened admission while paused")
	}
	setPause(false)
	f.reconcile(false)
	next, err := f.d.lastCommand(ctx, "next")
	if err != nil || next == nil || next.Backend != jobBackend || len(f.workerJobs()) != 2 {
		t.Fatalf("default Job command: %+v, %v", next, err)
	}
}

func TestStartedJobReservesItsStageAcrossTickets(t *testing.T) {
	f := newFixture(t)
	f.enqueue("t1", authorColumn, "low", time.Now().Add(-time.Hour))
	f.reconcile(false)
	first, err := f.d.lastCommand(t.Context(), "t1")
	if err != nil || first == nil {
		t.Fatalf("first command: %v %v", first, err)
	}
	if got := reportTo(t, f, first, "author-started"); got != 200 {
		t.Fatalf("start %d", got)
	}
	f.enqueue("second", authorColumn, "urgent", time.Now().Add(-time.Hour))
	f.signed("/", move("second", authorColumn))
	if len(f.workerJobs()) != 1 {
		t.Fatal("second card started while the first Job held the author stage")
	}
	if got := reportTo(t, f, first, "author-succeeded"); got != 200 {
		t.Fatalf("finish %d", got)
	}
	second, err := f.d.lastCommand(t.Context(), "second")
	if err != nil || second == nil || second.Backend != jobBackend || second.Phase != "issued" {
		t.Fatalf("second: %+v, %v", second, err)
	}
}
