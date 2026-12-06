package main

import (
	"bytes"
	"context"
	"errors"
	"os"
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

// What run-job.sh fills in, filled in the same way: the name, the labels on
// Job and pod, the repository annotation, the pinned image and the argv.
// Everything else is the template's, including the one-attempt shape.
func TestRenderedJobIsOneAttemptOfTheCommand(t *testing.T) {
	command := &workerCommand{ID: "ABC234", Repo: "TestOwner/testrepo", Stage: "author"}
	job, err := jobLaunch{task: "t1", image: testImage}.render(command)
	if err != nil {
		t.Fatal(err)
	}
	if job.Name != "kaneo-author-abc234" || job.Namespace != "claude-pods" {
		t.Errorf("Job is %s/%s, want claude-pods/kaneo-author-abc234", job.Namespace, job.Name)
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
		t.Errorf("unlabelable task: %v", err)
	}
	f.d.workerImage = func(context.Context) (string, error) { return "ghcr.io/test/claude-task:latest", nil }
	if _, err := f.d.prepareJob(t.Context(), "t1"); err == nil || !strings.Contains(err.Error(), "not digest-pinned") {
		t.Errorf("mutable tag: %v", err)
	}
	f.d.workerImage = func(context.Context) (string, error) {
		return "", errors.New("statefulsets.apps \"claude-task\" is forbidden")
	}
	if _, err := f.d.prepareJob(t.Context(), "t1"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Errorf("unreadable image: %v", err)
	}
}

func TestBackendLabelSelectsTheBackend(t *testing.T) {
	for _, tc := range []struct {
		name   string
		labels []string
		want   string
		refuse string
	}{
		{"Default", []string{"repo:testrepo"}, sessionBackend, ""},
		{"Job", []string{"repo:testrepo", "backend:job"}, jobBackend, ""},
		{"Session", []string{"backend:session"}, sessionBackend, ""},
		{"Repeated", []string{"backend:job", "backend:job"}, jobBackend, ""},
		{"Unknown", []string{"backend:pool"}, "", "names no execution backend"},
		{"Both", []string{"backend:job", "backend:session"}, "", "more than one execution backend"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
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
		t.Fatal(err)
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
		t.Fatal(err)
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
		job := a.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
		if err := f.cluster.Tracker().Add(job); err != nil {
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
	if err := f.cluster.Tracker().Delete(batchv1.SchemeGroupVersion.WithResource("jobs"), "claude-pods", name); err != nil {
		f.t.Fatal(err)
	}
}
