package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"
)

// The embedded template is the homelab repository's job.yaml, byte for
// byte. The two repositories cannot share a file, so CI holds them equal.
func TestWorkerJobTemplateMatchesHomelab(t *testing.T) {
	upstream, err := os.ReadFile(homelabPath(t, "claude-pods/worker/job.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(upstream, workerJobTemplate) {
		t.Fatal("worker-job.yaml differs from claude-pods/worker/job.yaml; copy the homelab file over it, the dispatcher runs the agreed spec and nothing else")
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
	gotJSON, wantJSON := mustJSON(t, got), mustJSON(t, &want)
	if gotJSON != wantJSON {
		t.Errorf("render differs from run-job.sh --render\n got: %s\nwant: %s", gotJSON, wantJSON)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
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
		return "", errors.New("statefulsets.apps \"claude-task\" is forbidden")
	}
	if _, err := f.d.prepareJob(t.Context(), "t1"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Errorf("prepareJob with an unreadable image = %v, want the API server's forbidden error", err)
	}
}

func TestBackendLabelSelectsTheBackend(t *testing.T) {
	for _, tc := range []struct {
		name       string
		jobDefault bool
		labels     []string
		want       string
		refuse     string
	}{
		{name: "JobDefault", jobDefault: true, want: jobBackend},
		{name: "NoSessionAfterCutover", jobDefault: true, labels: []string{"backend:session"}, refuse: "conflicts with the deployment"},
		{name: "Default", labels: []string{"repo:testrepo"}, want: sessionBackend},
		{name: "Job", labels: []string{"repo:testrepo", "backend:job"}, want: jobBackend},
		{name: "Session", labels: []string{"backend:session"}, want: sessionBackend},
		{name: "Repeated", labels: []string{"backend:job", "backend:job"}, want: jobBackend},
		{name: "Unknown", labels: []string{"backend:pool"}, refuse: "names no execution backend"},
		{name: "Both", labels: []string{"backend:job", "backend:session"}, refuse: "more than one execution backend"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			if tc.jobDefault {
				f.d.defaultBackend = jobBackend
			}
			f.kaneo.labels["t1"] = tc.labels
			got, err := f.d.taskBackend(t.Context(), "t1")
			if tc.refuse != "" {
				if !errors.Is(err, errWorkflowBlocked) || !strings.Contains(err.Error(), tc.refuse) {
					t.Fatalf("err = %v, want a hold saying %q", err, tc.refuse)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("taskBackend = %q, %v; want %q", got, err, tc.want)
			}
		})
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

// A card labelled backend:job runs as a Job from either entry path: no
// wake, no exec into a session pod, one Job named after the command, and
// the command records the backend it was issued on.
func TestOptedInCardRunsAsAJobFromEitherEntryPath(t *testing.T) {
	for _, entry := range []string{"webhook", "reconcile"} {
		t.Run(entry, func(t *testing.T) {
			f := newFixture(t)
			f.optIntoJobs()
			if entry == "webhook" {
				f.signed("/", move("t1", "to-do"))
			} else {
				f.reconcile(false)
			}
			f.wantUntouched()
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
			// The worker on that Job fetches the same frozen prompt and
			// reports the same way a session worker does.
			if got := reportTo(t, f, command, "author-started"); got != 200 {
				t.Fatalf("start from the Job: %d", got)
			}
		})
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
	f.wantUntouched()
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

// Switching a card from sessions to Jobs replaces nothing that is still
// running: the previous session attempt's pod lock is probed first, the
// way the session path probes it, and the set is woken to probe it.
func TestSwitchingToJobsWaitsForThePreviousSessionAttempt(t *testing.T) {
	f := newFixture(t)
	f.stale("to-do")
	previous := commandFor(t, f, "to-do")
	previous.Phase = "running"
	previous.StartedAt = time.Now().Add(-24 * time.Hour)
	f.saveRecord("t1", previous)
	f.optIntoJobs()
	f.pods.busy = true
	f.sweepSkips("pod busy")
	if jobs := f.workerJobs(); len(jobs) != 0 {
		t.Fatalf("a Job was created beside a running session worker: %v", jobs)
	}
	if got := f.pods.actions(); !slices.Equal(got, []string{"wake", "exec"}) {
		t.Errorf("actions = %q, want the wake and the probe", got)
	}
	f.pods.busy = false
	f.reconcile(false)
	jobs := f.workerJobs()
	command, err := f.d.lastCommand(t.Context(), "t1")
	if err != nil || command == nil || command.ID == previous.ID || command.Backend != jobBackend || len(jobs) != 1 || jobs[0].Name != jobName(command) {
		t.Fatalf("after the lock was released: command=%+v err=%v jobs=%v; want a new job command and its Job", command, err, jobs)
	}
}

// Switching back to sessions settles the previous Job attempt first, and
// the session launch carries the session backend on its command.
func TestSwitchingToSessionsSettlesThePreviousJob(t *testing.T) {
	f := newFixture(t)
	f.optIntoJobs()
	f.signed("/", move("t1", "to-do"))
	previous, err := f.d.lastCommand(t.Context(), "t1")
	if err != nil || previous == nil {
		t.Fatalf("lastCommand(t1) = %+v, %v; want the issued command", previous, err)
	}
	previous.Phase = "running"
	previous.StartedAt = time.Now().Add(-24 * time.Hour)
	f.saveRecord("t1", previous)
	f.kaneo.labels["t1"] = []string{"repo:testrepo"}
	f.sweepSkips("is active")
	f.wantNoLaunch()
	if err := f.d.jobs.Delete(t.Context(), jobName(previous), metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	f.reconcile(false)
	if l := f.pods.launches(); len(l) != 1 || l[0].pod != "claude-session-0" {
		t.Fatalf("launches = %v, want one in claude-session-0", l)
	}
	command, err := f.d.lastCommand(t.Context(), "t1")
	if err != nil || command == nil || command.ID == previous.ID || command.Backend != sessionBackend {
		t.Fatalf("command = %+v, %v; want a new session command", command, err)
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
	f.wantUntouched()
}

// A mislabelled card is held with its reason and does not stop the sweep.
func TestUnknownBackendLabelHoldsTheCard(t *testing.T) {
	f := newFixture(t)
	f.kaneo.labels["t1"] = []string{"repo:testrepo", "backend:pool"}
	f.signed("/", move("t1", "to-do"))
	f.wantUntouched()
	f.wantLog(`names no execution backend`)
	if jobs := f.workerJobs(); len(jobs) != 0 {
		t.Errorf("Jobs = %v, want none", jobs)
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
func TestPauseWhileIssuingThenResumeOnJobsAndRollBack(t *testing.T) {
	ctx := t.Context()
	f := newFixture(t)
	f.enqueue("t1", authorColumn, "high", time.Now().Add(-time.Hour))
	f.signed("/", move("t1", authorColumn))
	original, err := f.d.lastCommand(ctx, "t1")
	if err != nil || original == nil || original.Backend != sessionBackend {
		t.Fatalf("session command: %+v, %v", original, err)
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
	f.enqueue("next", authorColumn, "urgent", time.Now().Add(-time.Hour))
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
		t.Fatal("reservation did not race pause")
	}
	if got := reportTo(t, f, original, "author-succeeded"); got != 200 {
		t.Fatalf("paused worker completion: %d", got)
	}
	f.reconcile(false)
	after, err := f.d.lastCommand(ctx, "next")
	if err != nil || after != nil || len(f.pods.launches()) != 1 {
		t.Fatalf("new work while paused: %+v, %v", after, err)
	}
	// A replacement deployment reads the Job default but shares the pause.
	f.d.defaultBackend = jobBackend
	f.reconcile(false)
	if len(f.workerJobs()) != 0 {
		t.Fatal("rollout opened admission")
	}
	setPause(false)
	f.reconcile(false)
	next, err := f.d.lastCommand(ctx, "next")
	if err != nil || next == nil || next.Backend != jobBackend || len(f.workerJobs()) == 0 {
		t.Fatalf("default Job command: %+v, %v", next, err)
	}
	setPause(true)
	f.d.defaultBackend = sessionBackend
	// Existing Job records retain their original backend during rollback.
	still, err := f.d.lastCommand(ctx, "next")
	if err != nil || still.Backend != jobBackend {
		t.Fatalf("rollback rewrote attempt: %+v, %v", still, err)
	}
	setPause(false)
	f.enqueue("rollback", "mergeable", "urgent", time.Now().Add(-time.Hour))
	f.signed("/", move("rollback", "mergeable"))
	rolled, err := f.d.lastCommand(ctx, "rollback")
	if err != nil || rolled == nil || rolled.Backend != sessionBackend {
		t.Fatalf("rollback command: %+v, %v", rolled, err)
	}
}

func TestStartedJobReservesItsStageAcrossTickets(t *testing.T) {
	f := newFixture(t)
	f.d.defaultBackend = jobBackend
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

func TestJobAdmissionWaitsForAnotherCardsSessionLock(t *testing.T) {
	f := newFixture(t)
	f.enqueue("t1", authorColumn, "low", time.Now().Add(-time.Hour))
	f.reconcile(false)
	first, err := f.d.lastCommand(t.Context(), "t1")
	if err != nil || first == nil || reportTo(t, f, first, "author-started") != 200 {
		t.Fatalf("start session: %+v, %v", first, err)
	}
	f.pods.busy = true
	f.enqueue("second", authorColumn, "urgent", time.Now().Add(-time.Hour))
	f.kaneo.labels["second"] = append(f.kaneo.labels["second"], "backend:job")
	f.reconcile(false)
	if jobs := f.workerJobs(); len(jobs) != 0 {
		t.Fatalf("started Jobs alongside the session: %v", jobs)
	}
	f.pods.busy = false
	if got := reportTo(t, f, first, "author-succeeded"); got != 200 {
		t.Fatalf("finish session: %d", got)
	}
	second, err := f.d.lastCommand(t.Context(), "second")
	if err != nil || second == nil || second.Backend != jobBackend || len(f.workerJobs()) != 1 {
		t.Fatalf("next Job: %+v, %v", second, err)
	}
}
