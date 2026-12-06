package main

// The Job backend runs one issued command as one Kubernetes Job on the task
// image, on a pod that owns nothing durable. The session backend in
// dispatch.go, which execs into a role-pinned session pod, stays the
// default; a card opts into Jobs with a label, and the backend it ran on is
// recorded on its command. What the two backends share - command ownership,
// attempt fencing, the frozen prompt, every gate - lives in runStage and
// issueCommand; only the launch and the settle differ.

import (
	"context"
	_ "embed"
	"fmt"
	"log/slog"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/yaml"
)

const (
	sessionBackend = "session"
	jobBackend     = "job"

	// backendLabelPrefix selects a card's execution backend, as repo: names
	// its repository: backend:job opts one card into the Job backend. The
	// label is on the card, where a human reads it, and nothing on the
	// dispatcher side can switch every card at once; that is a later
	// change to this default.
	backendLabelPrefix = "backend:"

	// taskSet is the StatefulSet whose pinned image a worker Job runs.
	// argocd-image-updater writes the digest there, and the dispatcher
	// reads it and nothing else: the set is never scaled or exec'd into.
	taskSet = "claude-task"
)

// workerJobTemplate is claude-pods/worker/job.yaml from the homelab
// repository, byte for byte: the agreed worker spec. The dispatcher fills in
// the one attempt the way run-job.sh there does. CI holds the two copies
// equal (TestWorkerJobTemplateMatchesHomelab), so a change to the spec is a
// change to both repositories and a dispatcher rollout.
//
//go:embed worker-job.yaml
var workerJobTemplate []byte

// imageReader reads the image the task StatefulSet currently pins.
type imageReader func(ctx context.Context) (string, error)

// taskBackend is the backend a card selects, or the session default. The
// label is read at launch, so changing it affects the next attempt; the
// attempt then records the backend it was issued on.
func (d *dispatcher) taskBackend(ctx context.Context, id string) (string, error) {
	labels, err := d.taskLabels(ctx, id)
	if err != nil {
		return "", err
	}
	backend := ""
	for _, label := range labels {
		value, found := strings.CutPrefix(label, backendLabelPrefix)
		if !found {
			continue
		}
		if value != sessionBackend && value != jobBackend {
			return "", blocked("label %q names no execution backend", label)
		}
		if backend != "" && backend != value {
			return "", blocked("card selects more than one execution backend")
		}
		backend = value
	}
	if backend == "" {
		backend = sessionBackend
	}
	return backend, nil
}

// jobName is the Job that runs a command: kaneo-<stage>-<command>, the ID
// lowercased into a DNS label. run-job.sh names a hand-launched attempt the
// same way, so one rule finds either, and a retried create after a lost
// response meets its own Job rather than making a second one.
func jobName(command *workerCommand) string {
	return "kaneo-" + command.Stage + "-" + strings.ToLower(command.ID)
}

// jobLaunch is everything a Job needs besides the command, gathered before
// the command is issued: a failure here must not leave an issued command
// waiting out its retry timer for a Job that was never going to exist.
type jobLaunch struct {
	task  string
	image string
}

func (d *dispatcher) prepareJob(ctx context.Context, task string) (jobLaunch, error) {
	image, err := d.workerImage(ctx)
	if err != nil {
		return jobLaunch{}, fmt.Errorf("worker image: %w", err)
	}
	// run-job.sh refuses the same: an attempt records the exact image it
	// ran, and a build landing on :latest then changes only later attempts.
	if !strings.Contains(image, "@sha256:") {
		return jobLaunch{}, fmt.Errorf("%s image %q is not digest-pinned; refusing to launch an attempt on a mutable tag", taskSet, image)
	}
	if errs := validation.IsValidLabelValue(task); len(errs) > 0 {
		return jobLaunch{}, fmt.Errorf("task %q cannot label a Job: %s", task, strings.Join(errs, "; "))
	}
	return jobLaunch{task: task, image: image}, nil
}

// render fills the one attempt into the template exactly as run-job.sh
// does: the name, the stage/task/command labels on Job and pod alike, the
// repository annotation, the pinned image and the worker's argv.
func (l jobLaunch) render(command *workerCommand) (*batchv1.Job, error) {
	var job batchv1.Job
	if err := yaml.UnmarshalStrict(workerJobTemplate, &job); err != nil {
		return nil, fmt.Errorf("worker Job template: %w", err)
	}
	containers := job.Spec.Template.Spec.Containers
	if len(containers) != 1 {
		return nil, fmt.Errorf("worker Job template has %d containers, want the one worker", len(containers))
	}
	if job.Labels == nil || job.Spec.Template.Labels == nil {
		return nil, fmt.Errorf("worker Job template lacks labels on the Job or its pod; the log collector selects by them")
	}
	job.Name = jobName(command)
	// The namespaced Jobs client says where the Job lands; the template's
	// namespace is homelab's, and the dispatcher's is DISPATCH_NS.
	job.Namespace = ""
	if job.Annotations == nil {
		job.Annotations = map[string]string{}
	}
	job.Annotations["kaneo/repo"] = command.Repo
	for key, value := range map[string]string{"kaneo/stage": command.Stage, "kaneo/task": l.task, "kaneo/command": command.ID} {
		job.Labels[key] = value
		job.Spec.Template.Labels[key] = value
	}
	containers[0].Image = l.image
	containers[0].Args = []string{command.Stage, l.task, command.Repo, command.ID}
	return &job, nil
}

// launchJob creates the command's Job. The record already exists, so the
// worker can fetch its prompt the moment the pod starts; there is no
// acknowledgment to wait for, as the session launch has, because the Job's
// existence is the acknowledgment and its start report is the next signal.
func (d *projectDispatcher) launchJob(ctx context.Context, c card, command *workerCommand, launch jobLaunch) error {
	job, err := launch.render(command)
	if err != nil {
		return err
	}
	slog.Info("start", "project", d.project, "task", c.name(), "repo", command.Repo, "backend", jobBackend, "job", job.Name)
	// AlreadyExists is this attempt, not a second worker: the name is the
	// command's, so what exists is a create whose response was lost, retried.
	if _, err := d.jobs.Create(ctx, job, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create Job %s: %w", job.Name, err)
	}
	slog.Info("launched", "project", d.project, "task", c.name(), "repo", command.Repo, "backend", jobBackend, "job", job.Name, "image", launch.image)
	return nil
}

// settleJob is the Job backend's answer to the session pod's lock probe:
// may anything from this command's attempt still write to the task branch?
// Only a Job that is gone says no, and that is the one state accepted here.
//
// A session command has no Job and costs one NotFound, which makes the
// check safe to run on any unfinished command, including a record an older
// dispatcher rewrote without its backend. A Job still running is left to
// finish or to be deleted by hand, as a held session lock is. A Job that
// reached a terminal condition is deleted with foreground propagation: the
// condition arrives while its pod may still be in the 180-second grace that
// pushes a checkpoint, and under that policy the Job object outlives the
// pod, so NotFound on a later pass is the proof the pod is gone. The log is
// in Loki by then.
func (d *dispatcher) settleJob(ctx context.Context, command *workerCommand) error {
	name := jobName(command)
	job, err := d.jobs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check worker Job %s: %w", name, err)
	}
	if !jobFinished(job) {
		return fmt.Errorf("Job %s is active: %w", name, errWorkStarted)
	}
	if job.DeletionTimestamp == nil {
		policy := metav1.DeletePropagationForeground
		err := d.jobs.Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &policy})
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("settle worker Job %s: %w", name, err)
		}
		slog.Info("settling finished worker Job", "job", name, "command", command.ID)
	}
	return fmt.Errorf("Job %s is settling: %w", name, errWorkStarted)
}

// jobFinished is a terminal Job condition. It says the controller is done
// with the Job, not that its pod has exited: see settleJob.
func jobFinished(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}
