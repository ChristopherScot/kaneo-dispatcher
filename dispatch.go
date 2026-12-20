// Binary kaneo-dispatcher launches worker stages for Kaneo card movements.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	typedbatchv1 "k8s.io/client-go/kubernetes/typed/batch/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

// authorColumn is the column the author stage starts from. Named because
// the sweep hands stranded cards back to this route by key.
const authorColumn = "to-do"

// backlogColumn is where cards wait before any stage; daily promotion moves
// them from here to authorColumn.
const backlogColumn = "backlog"

// routes maps dispatching columns to stages; other movements are audit-only.
var routes = map[string]string{
	authorColumn: "author",
	"in-review":  "test",
	"mergeable":  "merge",
}

// A dispatcher holds what one deployment of this service was configured
// with. Everything is read once at startup: the secrets arrive as
// environment variables, and the Deployment is annotated to restart when
// the Secret behind them changes, so a rotated credential reaches a
// running pod by replacing it.
type dispatcher struct {
	operatorKeys   operatorKeys
	owner          string                   // GitHub owner allowed for all worker stages
	branchPrefix   string                   // a stage branches from the task id; the sweep looks it up
	projects       []projectConfig          // allowlist for new work
	reviewProfiles map[string]reviewProfile // immutable after startup
	kaneoURL       string
	githubURL      string
	apiKey         string // Kaneo: reads a card's labels, and the board
	secret         []byte // the HMAC key Kaneo signs deliveries with
	ghToken        string
	stale          time.Duration                  // grace period after a worker starts
	unclaimed      time.Duration                  // retry delay when no worker has started
	jobs           typedbatchv1.JobInterface      // worker Jobs, named after their commands
	workerImage    imageReader                    // the task image a worker Job runs
	workerLogs     *lokiExplore                   // where a worker's retained log lines can be watched; nil posts no link
	stateMaps      typedcorev1.ConfigMapInterface // the runtime ConfigMaps: workflows, commands, promotion
	kaneoLimit     kaneoCooldown
	sweepMu        sync.Mutex // prevent overlapping asynchronous sweeps
	promoteMu      sync.Mutex // prevent overlapping promotions; separate so a sweep cannot cost the day's promotion
	usage          usageReader
	minRemaining   float64 // share of each Claude window that must remain for a promotion
	now            func() time.Time
	client         *http.Client

	// inflight counts work started after a 202 was already sent, which
	// includes Kaneo, GitHub and Kubernetes requests. Launched Jobs
	// outlive this process.
	inflight sync.WaitGroup
}

// fromEnv is the production configuration.
func fromEnv() (*dispatcher, error) {
	// Refused at startup rather than at the first use: without any of
	// these the pod is healthy, answers every delivery, and never does the
	// right thing - a 401 to each one without the secret, a "cannot read
	// labels" for each one without the key, the wrong board for the sweep
	// without the project. A crash loop is visible; that is not.
	var missing []string
	need := func(key string) string {
		v := os.Getenv(key)
		if v == "" {
			missing = append(missing, key)
		}
		return v
	}
	secret := need("KANEO_WEBHOOK_SECRET")
	apiKey := need("KANEO_API_KEY")
	// No default here: config.yaml always sets it, and is where it is tuned.
	minRemainingSetting := need("AUTOPROMOTE_MIN_REMAINING")
	projects, projectErr := parseProjects(os.Getenv("KANEO_PROJECTS"), os.Getenv("KANEO_PROJECT_ID"))
	if len(missing) > 0 {
		return nil, fmt.Errorf("%s not set; see config.yaml", strings.Join(missing, ", "))
	}
	if projectErr != nil {
		return nil, projectErr
	}
	profiles, err := loadReviewProfiles(reviewProfileFiles)
	if err != nil {
		return nil, err
	}
	if err := validateProjectProfiles(projects, profiles); err != nil {
		return nil, err
	}
	stale, err := time.ParseDuration(envOr("RECONCILE_STALE", "4h"))
	if err != nil || stale <= 0 {
		return nil, fmt.Errorf("RECONCILE_STALE must be a positive duration")
	}
	unclaimed, err := time.ParseDuration(envOr("RECONCILE_UNCLAIMED", "15m"))
	if err != nil || unclaimed <= 0 {
		return nil, fmt.Errorf("RECONCILE_UNCLAIMED must be a positive duration")
	}
	minRemaining, err := strconv.ParseFloat(minRemainingSetting, 64)
	if err != nil || minRemaining < 0 || minRemaining >= 1 {
		return nil, fmt.Errorf("AUTOPROMOTE_MIN_REMAINING must be a fraction in [0, 1)")
	}
	// Older binaries read this during rollout and default to sessions if unset.
	if backend := envOr("KANEO_DEFAULT_BACKEND", jobBackend); backend != jobBackend {
		return nil, fmt.Errorf("KANEO_DEFAULT_BACKEND must be job, got %q", backend)
	}
	pods, err := newPodClient(envOr("DISPATCH_NS", "claude-pods"))
	if err != nil {
		return nil, err
	}
	workerLogs, err := newLokiExplore(os.Getenv("GRAFANA_URL"), os.Getenv("LOKI_DATASOURCE"))
	if err != nil {
		return nil, err
	}
	return &dispatcher{
		owner:          envOr("NIGHTLY_OWNER", "ChristopherScot"),
		branchPrefix:   envOr("KANEO_BRANCH_PREFIX", "fix/"),
		projects:       projects,
		reviewProfiles: profiles,
		kaneoURL:       envOr("KANEO_API_URL", "http://kaneo.kaneo.svc.cluster.local:5173"),
		githubURL:      envOr("GITHUB_API_URL", "https://api.github.com"),
		apiKey:         apiKey,
		secret:         []byte(secret),
		// Legacy standalone webhooks can launch without GitHub access.
		// Workflow dependency/completion gates fail closed if it is unavailable.
		ghToken:      os.Getenv("GITHUB_TOKEN"),
		stale:        stale,
		unclaimed:    unclaimed,
		stateMaps:    pods.maps,
		jobs:         pods.jobs,
		workerImage:  pods.image,
		workerLogs:   workerLogs,
		usage:        pods.usage,
		minRemaining: minRemaining,
		client:       &http.Client{Timeout: 30 * time.Second},
	}, nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// card is a task as both the webhook and the board describe it.
type card struct {
	Title       string `json:"title"`
	Description string `json:"description"`
	Status      string `json:"status"`
	Project     string `json:"projectId"`
	// ID is the raw task id. It is what a stage is handed, so it is what
	// names the branch (fix/<ID>) and what the sweep looks up on GitHub:
	// PR #98 is on fix/d3kgbstyuu5mmygqtorppai2, not fix/CLA-13.
	ID string `json:"id"`
	// TicketID is the CLA-13 a human reads. Display only - the webhook
	// payload does not even carry it.
	TicketID string `json:"ticketId"`
	// CreatedAt is the sweep's clock for a card that was never moved.
	CreatedAt  string `json:"createdAt"`
	Priority   string `json:"priority"`
	queueVisit *time.Time
}

// name is what the log calls the card.
func (c card) name() string {
	if c.TicketID != "" {
		return c.TicketID
	}
	if c.ID != "" {
		return c.ID
	}
	return "?"
}

// delivery is the part of a Kaneo webhook payload this reads. The task
// object carries only id, number, title, status, statusName, priority and
// url - no labels, which is why repoForTask asks the API instead.
type delivery struct {
	Event string `json:"event"`
	Task  card   `json:"task"`
	Data  struct {
		NewStatus string `json:"newStatus"`
		OldStatus string `json:"oldStatus"`
	} `json:"data"`
}

// webhook is what Kaneo posts to when a card changes column.
func (d *dispatcher) webhook(w http.ResponseWriter, r *http.Request) {
	raw, ok := d.verifiedBody(w, r)
	if !ok {
		return
	}
	// Answer before doing the work: Kaneo records delivery health, and a
	// response that waits on a pod run would read as a failed delivery.
	w.WriteHeader(http.StatusAccepted)

	var ev delivery
	if err := json.Unmarshal(raw, &ev); err != nil {
		slog.Warn("reject", "reason", "unparseable body", "err", err)
		return
	}
	if ev.Event != "task.status_changed" {
		slog.Info("ignore", "event", ev.Event)
		return
	}
	column := ev.Data.NewStatus
	previous := ev.Data.OldStatus
	if previous == "" {
		previous = column
	}
	if _, err := fsmEvent(r.Context(), newObservationFSM(previous), "observe-"+column); err != nil {
		slog.Warn("unknown board transition", "err", err)
		return
	}
	_, ok = routes[column]
	if !ok {
		// Inert columns are logged, not dropped: this is the audit trail
		// of every card movement, Chris's included.
		slog.Info("noop", "task", ev.Task.name(), "column", column)
		return
	}
	if ev.Task.ID == "" {
		slog.Warn("skip", "task", ev.Task.name(), "column", column, "reason", "payload names no task id")
		return
	}
	d.detach(r, func(ctx context.Context) { d.runSweep(ctx, false) })
}

// detach runs work after the response has gone. The context keeps the
// request's values but not its cancellation, which fires the moment the
// handler returns - before the work has made its first call.
func (d *dispatcher) detach(r *http.Request, work func(ctx context.Context)) {
	ctx := context.WithoutCancel(r.Context())
	d.inflight.Go(func() { work(ctx) })
}

var (
	errStageBusy   = errors.New("stage busy")
	errCardChanged = errors.New("card changed before launch")
	// A worker that recently started, an issued command inside its retry
	// window, or a Job that is still present: each is one attempt that
	// nothing may replace yet.
	errWorkStarted = errors.New("a previous attempt still reserves this stage")
)

// validateStage checks the repository and execution labels using the same
// snapshot that passed the workflow and manual gates.
func (d *projectDispatcher) validateStage(ctx context.Context, id, repo string) error {
	check := d.readWorkflow()
	if err := check.settledGate(ctx, id); err != nil {
		return err
	}
	sameRepo, err := check.taskInRepository(ctx, id, repo)
	if err != nil {
		return err
	}
	if !sameRepo {
		return errCardChanged
	}
	labels, err := check.taskLabels(ctx, id)
	if err != nil {
		return err
	}
	return validateJobLabels(labels)
}

// Both webhook and reconciliation issue a frozen command before creating its Job.
func (d *projectDispatcher) runStage(ctx context.Context, repo string, st string, c card, column string) error {
	if err := d.requireRepository(repo); err != nil {
		return err
	}
	if err := d.validateStage(ctx, c.ID, repo); err != nil {
		return err
	}
	cm, err := d.commandStore(ctx)
	if err != nil {
		return err
	}
	if dispatchPaused(cm) {
		return blocked("dispatch paused")
	}
	launch, err := d.prepareJob(ctx, c.ID)
	if err != nil {
		return err
	}
	// Recheck the visit after preparing the Job. A human or another
	// dispatcher may have acted since the board snapshot.
	var current struct {
		ID        string `json:"id"`
		ProjectID string `json:"projectId"`
		Status    string `json:"status"`
		Priority  string `json:"priority"`
	}
	if err := d.kaneo(ctx, "/task/"+url.PathEscape(c.ID), &current); err != nil {
		return err
	}
	if current.ID == "" || current.ProjectID == "" || current.Status == "" {
		return fmt.Errorf("task response is missing id, projectId or status")
	}
	if current.ID != c.ID || current.ProjectID != d.project || current.Status != column {
		return errCardChanged
	}
	work, err := d.taskWork(ctx, c.ID, st)
	if err != nil {
		return err
	}
	if c.queueVisit != nil && (!work.enteredAt.Equal(*c.queueVisit) || current.Priority != c.Priority) {
		return errCardChanged
	}
	if !work.startedAt.IsZero() && time.Since(work.startedAt) < d.stale {
		return errWorkStarted
	}
	command, err := d.issueCommand(ctx, c.ID, repo, column, st, work)
	if err != nil {
		return err
	}
	return d.launchJob(ctx, c, command, launch)
}

var repositorySlug = regexp.MustCompile(`^[A-Za-z0-9-]+/[A-Za-z0-9_.-]+$`)

func (d *dispatcher) repositoryAllowed(repo string) bool {
	owner, name, ok := strings.Cut(repo, "/")
	return ok && d.owner != "" && strings.EqualFold(owner, d.owner) && repositorySlug.MatchString(repo) && name != "." && name != ".."
}

func (d *dispatcher) requireRepository(repo string) error {
	if !d.repositoryAllowed(repo) {
		return blocked("repository %q is outside allowed owner %s/*", repo, d.owner)
	}
	return nil
}

type repositoryInfo struct {
	FullName      string `json:"full_name"`
	DefaultBranch string `json:"default_branch"`
}

func (d *dispatcher) ownedRepository(ctx context.Context, repo string) (repositoryInfo, error) {
	var info repositoryInfo
	if err := d.requireRepository(repo); err != nil {
		return info, err
	}
	if err := d.github(ctx, "/repos/"+repo, &info); err != nil {
		return info, err
	}
	if !strings.EqualFold(info.FullName, repo) {
		return info, blocked("repository identity changed; update the task label")
	}
	return info, nil
}

// repoForTask is the repo a card is for, as owner/name, from its
// repo:<name> label. An error is a lookup that failed, which is a different
// thing from ok being false.
func (d *dispatcher) repoForTask(ctx context.Context, id string) (repo string, ok bool, err error) {
	repos, err := d.taskRepositories(ctx, id)
	if err != nil {
		return "", false, err
	}
	repo, ok = singleRepository(repos)
	return repo, ok, nil
}

func (d *dispatcher) taskRepositories(ctx context.Context, id string) ([]string, error) {
	labels, err := d.taskLabels(ctx, id)
	if err != nil {
		return nil, err
	}
	return d.repositories(labels), nil
}

// repositories is every repo: label among labels, as owner/name. A label
// without an owner resolves under the default one, the same way the scripts
// resolve it; this is the one place that happens, so every later comparison
// and lookup sees the same string.
func (d *dispatcher) repositories(labels []string) []string {
	var repos []string
	for _, l := range labels {
		if r, found := strings.CutPrefix(l, "repo:"); found {
			if !strings.Contains(r, "/") {
				r = d.owner + "/" + r
			}
			repos = append(repos, r)
		}
	}
	return repos
}

// singleRepository is the one repository a card is for, or ok false when the
// card carries no repo: label or more than one.
func singleRepository(repos []string) (repo string, ok bool) {
	if len(repos) != 1 {
		return "", false
	}
	return repos[0], true
}

// taskLabels is every label name on a card. /api/label/task/{id}, not
// /api/task/{id}: the task endpoint does not return labels at all.
// A pass caches this read; see workflowRead.
func (d *dispatcher) taskLabels(ctx context.Context, id string) ([]string, error) {
	var labels []struct {
		Name string `json:"name"`
	}
	if err := d.kaneo(ctx, "/label/task/"+url.PathEscape(id), &labels); err != nil {
		return nil, err
	}
	if labels == nil {
		return nil, fmt.Errorf("task labels for %s are not an array", id)
	}
	names := make([]string, len(labels))
	for i, l := range labels {
		names[i] = l.Name
	}
	return names, nil
}

// kaneo GETs a path under /api and decodes the JSON it returns.
func (d *dispatcher) kaneo(ctx context.Context, p string, out any) error {
	return d.kaneoRequest(ctx, http.MethodGet, p, nil, out)
}

// getJSON reads a JSON response; callers validate endpoint-specific fields.
func getJSON(ctx context.Context, client *http.Client, u, bearer string, out any) error {
	return requestJSON(ctx, client, http.MethodGet, u, bearer, nil, out)
}
