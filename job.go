package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"time"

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

	// Argo CD pins the worker image on this credential-free Deployment.
	taskImageCache = "claude-task-image-cache"

	// The labels a worker pod carries for the log collector, which
	// mirrors each kaneo/<name> into Loki as kaneo_<name> (lokiLabel):
	// backend and stage as stream labels, task and command as structured
	// metadata. The template sets the backend; render fills the other three.
	backendLabel = "kaneo/backend"
	stageLabel   = "kaneo/stage"
	taskLabel    = "kaneo/task"
	commandLabel = "kaneo/command"

	// apiTimeout bounds each Job backend call to the API server, as
	// loadStateMap bounds the ConfigMap reads: the sweep holds its lock
	// through these, and the detached request context has no deadline.
	apiTimeout = 30 * time.Second
)

// CI checks this Job spec against claude-pods/worker/job.yaml in homelab.
// Only the per-attempt values filled by render may vary.
//
//go:embed worker-job.yaml
var workerJobTemplate []byte

// imageReader reads the worker image from the cache Deployment.
type imageReader func(ctx context.Context) (string, error)

// Both worker and usage Jobs run the image pinned by Argo CD.
func (read imageReader) pinned(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, apiTimeout)
	defer cancel()
	image, err := read(ctx)
	if err != nil {
		return "", fmt.Errorf("worker image: %w", err)
	}
	if name, digest, ok := strings.Cut(image, "@"); !ok || name == "" || !imageDigest.MatchString(digest) {
		return "", fmt.Errorf("%s image %q is not digest-pinned", taskImageCache, image)
	}
	return image, nil
}

// An explicit backend label is a constraint. Never run a card requesting
// the retired session backend (or a backend we do not recognize) as a Job.
func validateJobLabels(labels []string) error {
	for _, label := range labels {
		if value, ok := strings.CutPrefix(label, "backend:"); ok && value != jobBackend {
			return blocked("unsupported execution label %q", label)
		}
	}
	return nil
}

// jobName is the Job that runs a command: kaneo-<stage>-<command>, the ID
// lowercased into a DNS label. run-job.sh names a hand-launched attempt the
// same way, so one rule finds either, and a retried create after a lost
// response meets its own Job rather than making a second one.
func jobName(command *workerCommand) string {
	return "kaneo-" + command.Stage + "-" + strings.ToLower(command.ID)
}

// jobLaunch is everything a Job needs besides the command, gathered and
// checked before the command is issued: a failure here must not leave an
// issued command waiting out its retry timer for a Job that was never going
// to exist, so render, which runs after, cannot fail.
type jobLaunch struct {
	task  string
	image string
	job   *batchv1.Job // the parsed template; render fills a copy
}

// prepareJob gathers and checks everything a Job for the task needs before
// its command is issued: the pinned image, the task as a label value, and
// the template. See jobLaunch.
func (d *dispatcher) prepareJob(ctx context.Context, task string) (jobLaunch, error) {
	image, err := d.workerImage.pinned(ctx)
	if err != nil {
		return jobLaunch{}, err
	}
	if errs := validation.IsValidLabelValue(task); len(errs) > 0 {
		return jobLaunch{}, fmt.Errorf("task %q cannot label a Job: %s", task, strings.Join(errs, "; "))
	}
	job, err := parseWorkerJob()
	if err != nil {
		return jobLaunch{}, err
	}
	return jobLaunch{task: task, image: image, job: job}, nil
}

// parseWorkerJob decodes the embedded template and checks the shape render
// fills in: one worker container, and labels on the Job and its pod. The
// template is a build-time constant, so a failure here is a build defect
// that fails every launch loudly, not a condition to handle.
func parseWorkerJob() (*batchv1.Job, error) {
	var job batchv1.Job
	if err := yaml.UnmarshalStrict(workerJobTemplate, &job); err != nil {
		return nil, fmt.Errorf("worker Job template: %w", err)
	}
	if n := len(job.Spec.Template.Spec.Containers); n != 1 {
		return nil, fmt.Errorf("worker Job template has %d containers, want the one worker", n)
	}
	if job.Labels == nil || job.Spec.Template.Labels == nil {
		return nil, fmt.Errorf("worker Job template lacks labels on the Job or its pod; the log collector selects by them")
	}
	if got := job.Spec.Template.Labels[backendLabel]; got != jobBackend {
		return nil, fmt.Errorf("worker Job template labels the pod %s=%q, want %q; the log link selects by it", backendLabel, got, jobBackend)
	}
	return &job, nil
}

// render fills the one attempt into the template exactly as run-job.sh
// does: the name, the stage/task/command labels on Job and pod alike, the
// repository annotation, the pinned image and the worker's argv.
func (l jobLaunch) render(command *workerCommand) *batchv1.Job {
	job := l.job.DeepCopy()
	job.Name = jobName(command)
	// The namespaced Jobs client says where the Job lands; the template's
	// namespace is homelab's, and the dispatcher's is DISPATCH_NS.
	job.Namespace = ""
	if job.Annotations == nil {
		job.Annotations = map[string]string{}
	}
	job.Annotations["kaneo/repo"] = command.Repo
	for key, value := range map[string]string{stageLabel: command.Stage, taskLabel: l.task, commandLabel: command.ID} {
		job.Labels[key] = value
		job.Spec.Template.Labels[key] = value
	}
	worker := &job.Spec.Template.Spec.Containers[0]
	worker.Image = l.image
	worker.Args = []string{command.Stage, l.task, command.Repo, command.ID}
	return job
}

// lokiLabel is the Loki label the collector mirrors a pod label into.
func lokiLabel(podLabel string) string {
	return strings.ReplaceAll(podLabel, "/", "_")
}

// lokiExplore is the Grafana that can show a worker's log lines: the
// collector keeps them in Loki under the pod's labels, so a command's
// stream can be watched from the card while the pod runs and found after
// it is gone. The zero value, nothing configured, links nothing.
type lokiExplore struct {
	grafanaURL string // the Grafana root URL, without a trailing slash
	datasource string // UID of its Loki datasource
}

// newLokiExplore reads the two settings together: one without the other
// is refused at startup rather than posted as a broken link.
func newLokiExplore(grafanaURL, datasource string) (lokiExplore, error) {
	if (grafanaURL == "") != (datasource == "") {
		return lokiExplore{}, fmt.Errorf("GRAFANA_URL and LOKI_DATASOURCE must be set together; see config.yaml")
	}
	return lokiExplore{grafanaURL: strings.TrimSuffix(grafanaURL, "/"), datasource: datasource}, nil
}

// commandURL is a Grafana Explore link to one command's lines, from the
// moment it was issued so the init container's pull is in view too.
func (l lokiExplore) commandURL(command *workerCommand) string {
	if l.grafanaURL == "" {
		return ""
	}
	// Stream labels select; the structured-metadata command filters after.
	expr := fmt.Sprintf(`{%s=%q, %s=%q} | %s=%q`, lokiLabel(backendLabel), jobBackend, lokiLabel(stageLabel), command.Stage, lokiLabel(commandLabel), command.ID)
	// Explore's URL state, as Grafana's own share links encode it.
	panes, err := json.Marshal(map[string]any{"a": map[string]any{
		"datasource": l.datasource,
		"queries":    []map[string]any{{"refId": "A", "datasource": map[string]string{"type": "loki", "uid": l.datasource}, "expr": expr}},
		"range":      map[string]string{"from": strconv.FormatInt(command.IssuedAt.UnixMilli(), 10), "to": "now"},
	}})
	if err != nil {
		panic(err) // maps of strings always marshal
	}
	return l.grafanaURL + "/explore?schemaVersion=1&orgId=1&panes=" + url.QueryEscape(string(panes))
}

// A worker can fetch its prompt as soon as the pod starts. Its start
// report acknowledges the command independently of the create response.
func (d *projectDispatcher) launchJob(ctx context.Context, c card, command *workerCommand, launch jobLaunch) error {
	job := launch.render(command)
	slog.Info("start", "project", d.project, "task", c.name(), "repo", command.Repo, "backend", jobBackend, "job", job.Name)
	ctx, cancel := context.WithTimeout(ctx, apiTimeout)
	defer cancel()
	// AlreadyExists is this attempt, not a second worker: the name is the
	// command's, so what exists is a create whose response was lost, retried.
	if _, err := d.jobs.Create(ctx, job, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create Job %s: %w", job.Name, err)
	}
	slog.Info("launched", "project", d.project, "task", c.name(), "repo", command.Repo, "backend", jobBackend, "job", job.Name, "image", launch.image)
	return nil
}

// Only a missing Job proves an unreported attempt has stopped. Request
// foreground deletion of terminal Jobs and wait for a later observation.
func (d *dispatcher) settleJob(ctx context.Context, command *workerCommand) error {
	return d.checkWorkerJob(ctx, command, true)
}

// Admission can clean up a terminal Job left by an unreported attempt.
// The promotion idle check only observes Jobs, including during a dry run.
func (d *dispatcher) checkWorkerJob(ctx context.Context, command *workerCommand, cleanup bool) error {
	ctx, cancel := context.WithTimeout(ctx, apiTimeout)
	defer cancel()
	if command.Backend != jobBackend {
		return blocked("cannot verify legacy session command %s; inspect before recovery", command.ID)
	}
	name := jobName(command)
	job, err := d.jobs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check worker Job %s: %w", name, err)
	}
	// An unscheduled or image-pulling pod still owns its command.
	if !jobFinished(job) {
		return fmt.Errorf("%w: worker Job %s is active", errWorkStarted, name)
	}
	// The terminal condition arrives while the pod may still be in the
	// 180-second grace that pushes a checkpoint. Under foreground propagation
	// the Job object outlives its pod, so NotFound on a later pass is the
	// proof the pod is gone. The log is in Loki by then.
	if cleanup && job.DeletionTimestamp == nil {
		policy := metav1.DeletePropagationForeground
		err := d.jobs.Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &policy})
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("settle worker Job %s: %w", name, err)
		}
		slog.Info("settling finished worker Job", "job", name, "command", command.ID)
	}
	return fmt.Errorf("%w: worker Job %s is settling", errWorkStarted, name)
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
