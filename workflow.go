package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/retry"
)

const workflowMap = "kaneo-workflows"
const manualLabel = "workflow:manual"

// The plan is fixed when the parent is activated. A move is claimed with a
// ConfigMap CAS before calling Kaneo, whose PUT API has no conditional update.
// A crash or timeout after that claim must be observed or recovered manually;
// replaying an uncertain PUT could overwrite a worker's newer status.
type workflow struct {
	// Canonical records the board's stable topological order when an explicit
	// dependency handoff has prioritized a different, equally valid order.
	Canonical    []string               `json:"canonical,omitempty"`
	Parked       map[string]parkedChild `json:"parked,omitempty"`
	Order        []string               `json:"order"`
	Index        int                    `json:"index"`
	Phase        workflowPhase          `json:"phase"`
	BacklogSince time.Time              `json:"backlogSince"`
	Pending      *workflowMove          `json:"pending,omitempty"`
}

type workflowMove struct {
	// Only a verified merge-succeeded report binds its command to the Done move.
	MergeCommand string    `json:"mergeCommand,omitempty"`
	Task         string    `json:"task"`
	From         string    `json:"from"`
	To           string    `json:"to"`
	Visit        time.Time `json:"visit"`
}

// Observations are live facts, not persisted states. In particular, a claimed
// move can still be waiting for an API response or need manual recovery.
type workflowObservation struct {
	ParentID, ParentStatus     string
	ParentVisit                time.Time
	ChildStatus                string
	ChildVisit, NextChildVisit time.Time
	ChildDone                  bool
	PendingStatus              string
	PendingVisit               time.Time
}

type workflowDecision struct {
	State   workflow
	Changed bool
	Move    *workflowMove
}

type taskRelation struct {
	Source string `json:"sourceTaskId"`
	Target string `json:"targetTaskId"`
	Type   string `json:"relationType"`
}

type workflowTask struct {
	ID      string `json:"id"`
	Project string `json:"projectId"`
	Status  string `json:"status"`
	Number  int    `json:"number"`
	Title   string `json:"title"`
}

// workflowRead shares task, relation, label and activity reads within one
// planning or validation pass. It is reset after a board write, a rate-limit
// wait and between launch gates, so an earlier move cannot leave
// the next decision using old board facts. Only successful reads are kept.
// A pass is sequential; these maps are never shared between requests.
//
// Every method declared on this type reads from the pass; anything reached
// through the embedded dispatcher, spelled r.projectDispatcher.X, is a fresh
// read. A fresh check that must still honour the pass's obligations runs on
// r.revalidation(). A check derived from a cached read is declared here as
// well as on the dispatcher, or pass callers silently get the fresh one.
type workflowRead struct {
	*projectDispatcher
	tasks           map[string]workflowTask
	links           map[string][]taskRelation
	labels          map[string][]string
	activity        map[string][]activityEntry
	generation      uint64
	applyingHandoff string
	obligations     map[string]taskRelation
}

func (d *projectDispatcher) readWorkflow() *workflowRead {
	r := &workflowRead{projectDispatcher: d}
	r.reset()
	return r
}

// reset drops every board fact and starts the pass again from Kaneo's current
// rate-limit generation. applyingHandoff and obligations are kept; an edge a
// caller wrote straight into links is a board fact and goes with the rest.
func (r *workflowRead) reset() {
	_, r.generation = r.kaneoLimit.state()
	r.tasks = make(map[string]workflowTask)
	r.links = make(map[string][]taskRelation)
	r.labels = make(map[string][]string)
	r.activity = make(map[string][]activityEntry)
}

// revalidation is a copy of the pass with its board facts reset; whatever
// reset keeps still applies, and obligations is shared with r, not copied, so
// the check must only read it. It is a copy rather than r.reset() so that
// r.fresh() keeps vouching for the facts the decision was planned from. The
// copy starts at the same or a later generation, so that one r.fresh() check
// covers the revalidation too.
func (r *workflowRead) revalidation() *workflowRead {
	check := *r
	check.reset()
	return &check
}

func (r *workflowRead) fresh() bool {
	_, generation := r.kaneoLimit.state()
	return r.generation == generation
}

// cached returns table[id] if present; otherwise it calls fetch and stores the
// result only on success.
func cached[V any](table map[string]V, id string, fetch func() (V, error)) (V, error) {
	if v, ok := table[id]; ok {
		return v, nil
	}
	v, err := fetch()
	if err == nil {
		table[id] = v
	}
	return v, err
}

func (r *workflowRead) workflowTask(ctx context.Context, id string) (workflowTask, error) {
	return cached(r.tasks, id, func() (workflowTask, error) { return r.projectDispatcher.workflowTask(ctx, id) })
}

func (r *workflowRead) relations(ctx context.Context, id string) ([]taskRelation, error) {
	return cached(r.links, id, func() ([]taskRelation, error) { return r.projectDispatcher.relations(ctx, id) })
}

func (r *workflowRead) taskLabels(ctx context.Context, id string) ([]string, error) {
	return cached(r.labels, id, func() ([]string, error) { return r.projectDispatcher.taskLabels(ctx, id) })
}

func (r *workflowRead) taskActivity(ctx context.Context, id string) ([]activityEntry, error) {
	return cached(r.activity, id, func() ([]activityEntry, error) { return r.projectDispatcher.taskActivity(ctx, id) })
}

func (r *workflowRead) manualTask(ctx context.Context, id string) (bool, error) {
	labels, err := r.taskLabels(ctx, id)
	return slices.Contains(labels, manualLabel), err
}

func (r *workflowRead) taskRepositories(ctx context.Context, id string) ([]string, error) {
	labels, err := r.taskLabels(ctx, id)
	if err != nil {
		return nil, err
	}
	return r.repositories(labels), nil
}

func (r *workflowRead) repoForTask(ctx context.Context, id string) (repo string, ok bool, err error) {
	repos, err := r.taskRepositories(ctx, id)
	if err != nil {
		return "", false, err
	}
	repo, ok = singleRepository(repos)
	return repo, ok, nil
}

func (r *workflowRead) taskInRepository(ctx context.Context, id, repo string) (bool, error) {
	actual, ok, err := r.repoForTask(ctx, id)
	return ok && strings.EqualFold(actual, repo), err
}

func (r *workflowRead) taskWork(ctx context.Context, id string, st string) (workState, error) {
	acts, err := r.taskActivity(ctx, id)
	if err != nil {
		return workState{}, err
	}
	return workFromActivity(id, acts, st)
}

func (r *workflowRead) cardHistory(ctx context.Context, id string) (workState, error) {
	return r.taskWork(ctx, id, "")
}

var errWorkflowBlocked = errors.New("workflow blocked")

func blocked(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errWorkflowBlocked, fmt.Sprintf(format, args...))
}

func (d *dispatcher) relations(ctx context.Context, id string) ([]taskRelation, error) {
	var relations []taskRelation
	err := d.kaneo(ctx, "/task-relation/"+url.PathEscape(id), &relations)
	if err == nil && relations == nil {
		err = fmt.Errorf("task relations for %s are not an array", id)
	}
	return relations, err
}

func relationChildren(relations []taskRelation, id string) []string {
	var children []string
	for _, r := range relations {
		if r.Type == "subtask" && r.Source == id {
			children = append(children, r.Target)
		}
	}
	sort.Strings(children)
	return slices.Compact(children)
}

func (d *projectDispatcher) workflowTask(ctx context.Context, id string) (workflowTask, error) {
	var task workflowTask
	if err := d.kaneo(ctx, "/task/"+url.PathEscape(id), &task); err != nil {
		return task, err
	}
	if task.ID != id || task.Project != d.project || task.Status == "" {
		return task, fmt.Errorf("invalid task %s or task outside configured project", id)
	}
	return task, nil
}

func (d *dispatcher) manualTask(ctx context.Context, id string) (bool, error) {
	labels, err := d.taskLabels(ctx, id)
	return slices.Contains(labels, manualLabel), err
}

func (d *projectDispatcher) completedWork(ctx context.Context, id string) (bool, error) {
	return d.readWorkflow().completedWork(ctx, id)
}

// completedWork requires both board completion and a merge into the repository's
// current default branch. Closing a PR, or merging it into a feature branch,
// does not release a dependent task.
func (r *workflowRead) completedWork(ctx context.Context, id string) (bool, error) {
	task, err := r.workflowTask(ctx, id)
	if err != nil || task.Status != "done" {
		return false, err
	}
	if err := r.requireYieldedDependency(ctx, id); err != nil {
		return false, err
	}
	pr, err := r.mergedWork(ctx, id)
	if err != nil || pr == nil {
		return false, err
	}
	return r.mergeVerified(ctx, id, pr.Number)
}

// mergedWork returns only qualifying, non-invalidated default-branch merges.
func (r *workflowRead) mergedWork(ctx context.Context, id string) (*pullRequest, error) {
	repo, ok, err := r.repoForTask(ctx, id)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, blocked("%s needs exactly one repo: label", id)
	}
	pr, err := r.taskPullRequest(ctx, repo, id)
	if err != nil || pr == nil || pr.MergedAt == nil {
		return nil, err
	}
	cm, err := r.commandStore(ctx)
	if err != nil {
		return nil, err
	}
	if raw := cm.Data[revertedPrefix+id]; raw != "" {
		var invalidated int
		if err := json.Unmarshal([]byte(raw), &invalidated); err != nil {
			return nil, err
		}
		if pr.Number <= invalidated {
			return nil, nil
		}
	}
	var repository struct {
		DefaultBranch string `json:"default_branch"`
	}
	if err := r.github(ctx, "/repos/"+repo, &repository); err != nil {
		return nil, err
	}
	if repository.DefaultBranch == "" {
		return nil, fmt.Errorf("repository %s has no default branch", repo)
	}
	if pr.Base.Ref != repository.DefaultBranch || !strings.EqualFold(pr.Base.Repo.FullName, repo) {
		return nil, nil
	}
	return pr, nil
}

// prerequisites returns the full dependency closure, ordered before their
// dependents. Both scheduling and launch gates use this walk, including paths
// through external tasks; neither can overlook an indirect sibling dependency.
func (r *workflowRead) prerequisites(ctx context.Context, id string) ([]string, error) {
	visiting, visited := map[string]bool{}, map[string]bool{}
	var path []string
	var dependencies []string
	var visit func(string) error
	visit = func(task string) error {
		if visiting[task] {
			return &dependencyCycle{append(slices.Clone(path[slices.Index(path, task):]), task)}
		}
		if visited[task] {
			return nil
		}
		visiting[task] = true
		path = append(path, task)
		rels, err := r.relations(ctx, task)
		if err != nil {
			return err
		}
		if edge, ok := r.obligations[task]; ok && !slices.Contains(rels, edge) {
			rels = append(slices.Clone(rels), edge)
		}
		for _, rel := range rels {
			if rel.Type == "blocks" && rel.Target == task {
				if err := visit(rel.Source); err != nil {
					return err
				}
			}
		}
		visiting[task] = false
		path = path[:len(path)-1]
		visited[task] = true
		if task != id {
			dependencies = append(dependencies, task)
		}
		return nil
	}
	err := visit(id)
	return dependencies, err
}

func (r *workflowRead) dependenciesReady(ctx context.Context, id string) error {
	dependencies, err := r.prerequisites(ctx, id)
	if err != nil {
		return err
	}
	for _, dependency := range dependencies {
		done, err := r.completedWork(ctx, dependency)
		if err != nil {
			return err
		}
		if !done {
			return blocked("waiting for %s to be Done with a merged PR", dependency)
		}
	}
	return nil
}

// Child order is a stable topological ordering; ticket number breaks ties.
// Nested or shared children are rejected until their semantics are supported.
func (r *workflowRead) workflowOrder(ctx context.Context, parent string, children []string) ([]string, error) {
	tasks := map[string]workflowTask{}
	dependencies := map[string][]string{}
	for _, id := range children {
		task, err := r.workflowTask(ctx, id)
		if err != nil {
			return nil, err
		}
		tasks[id] = task
		rels, err := r.relations(ctx, id)
		if err != nil {
			return nil, err
		}
		for _, rel := range rels {
			if rel.Type == "subtask" && (rel.Source == id || rel.Target == id && rel.Source != parent) {
				return nil, blocked("nested or shared subtask %s", id)
			}
		}
		prerequisites, err := r.prerequisites(ctx, id)
		if err != nil {
			return nil, err
		}
		for _, dependency := range prerequisites {
			if slices.Contains(children, dependency) {
				dependencies[id] = append(dependencies[id], dependency)
			}
		}
	}
	remaining := slices.Clone(children)
	sort.Slice(remaining, func(i, j int) bool {
		a, b := tasks[remaining[i]], tasks[remaining[j]]
		if a.Number == b.Number {
			return a.ID < b.ID
		}
		return a.Number < b.Number
	})
	var order []string
	for len(remaining) > 0 {
		next := -1
		for i, id := range remaining {
			ready := true
			for _, dep := range dependencies[id] {
				if !slices.Contains(order, dep) {
					ready = false
				}
			}
			if ready {
				next = i
				break
			}
		}
		if next == -1 {
			return nil, blocked("subtask dependency cycle")
		}
		order = append(order, remaining[next])
		remaining = slices.Delete(remaining, next, next+1)
	}
	return order, nil
}

func loadWorkflow(ctx context.Context, maps typedcorev1.ConfigMapInterface, parent string) (*corev1.ConfigMap, *workflow, error) {
	cm, err := loadStateMap(ctx, maps, workflowMap)
	if err != nil {
		return nil, nil, err
	}
	raw := cm.Data[parent]
	if raw == "" {
		return cm, nil, nil
	}
	var state workflow
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		return nil, nil, fmt.Errorf("workflow %s: %w", parent, err)
	}
	if len(state.Order) == 0 || state.Index < 0 || state.Index > len(state.Order) {
		return nil, nil, fmt.Errorf("invalid workflow state for %s", parent)
	}
	switch state.Phase {
	case readyChild, awaitingChild:
		if state.Index == len(state.Order) {
			return nil, nil, fmt.Errorf("workflow %s has no selected child in phase %s", parent, state.Phase)
		}
	case childrenComplete:
		if state.Index != len(state.Order) {
			return nil, nil, fmt.Errorf("workflow %s has unfinished children in completed phase", parent)
		}
	default:
		return nil, nil, fmt.Errorf("workflow %s has unknown phase %q", parent, state.Phase)
	}
	return cm, &state, nil
}

// loadStateMap reads one of the dispatcher's runtime ConfigMaps. A map that
// does not exist yet reads as empty; the first save creates it.
func loadStateMap(ctx context.Context, maps typedcorev1.ConfigMapInterface, name string) (*corev1.ConfigMap, error) {
	if maps == nil {
		return nil, fmt.Errorf("%s store not configured", name)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cm, err := maps.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}, Data: map[string]string{}}, nil
	}
	return cm, err
}

// stateWrite is one key's new value in a runtime ConfigMap.
type stateWrite struct {
	key   string
	value any
}

// updateStateMap applies one key change, decided from a fresh read of the
// named map, retrying the read and the decision when another writer got
// there first. An error from decide ends the update with nothing written;
// a zero stateWrite ends it the same way, as a decision that the map is
// already as it should be.
func updateStateMap(ctx context.Context, maps typedcorev1.ConfigMapInterface, name string, decide func(*corev1.ConfigMap) (stateWrite, error)) error {
	lostRace := func(err error) bool { return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) }
	return retry.OnError(retry.DefaultBackoff, lostRace, func() error {
		cm, err := loadStateMap(ctx, maps, name)
		if err != nil {
			return err
		}
		write, err := decide(cm)
		if err != nil || write.key == "" {
			return err
		}
		return saveState(ctx, maps, cm, write.key, write.value)
	})
}

// saveState writes one key of a runtime ConfigMap. Kubernetes
// resourceVersion is the compare-and-swap: a conflict stops this attempt
// before anything touches Kaneo, and the next webhook or sweep reads the
// winner.
func saveState(ctx context.Context, maps typedcorev1.ConfigMapInterface, cm *corev1.ConfigMap, key string, state any) error {
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[key] = string(raw)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var saved *corev1.ConfigMap
	if cm.ResourceVersion == "" {
		saved, err = maps.Create(ctx, cm, metav1.CreateOptions{})
	} else {
		saved, err = maps.Update(ctx, cm, metav1.UpdateOptions{})
	}
	if err == nil {
		cm.ResourceVersion = saved.ResourceVersion
	}
	return err
}

// parentChildren recognizes saved parents even after all their relations are
// removed. They must fail plan validation, never fall through to leaf handling.
func (r *workflowRead) parentChildren(ctx context.Context, id string) ([]string, bool, error) {
	rels, err := r.relations(ctx, id)
	if err != nil {
		return nil, false, err
	}
	children := relationChildren(rels, id)
	owner, err := r.workflowMembership(ctx, id)
	return children, len(children) > 0 || owner == id, err
}

// A parent can be paused without changing queue state. Validate its identity
// and manual gate here so orchestration and direct-child launches agree.
func (r *workflowRead) workflowParentTask(ctx context.Context, id string) (workflowTask, error) {
	task, err := r.workflowTask(ctx, id)
	if err != nil {
		return task, err
	}
	rels, err := r.relations(ctx, id)
	if err != nil {
		return task, err
	}
	for _, relation := range rels {
		if relation.Type == "subtask" && relation.Target == id {
			return task, blocked("nested parent %s", id)
		}
	}
	owner, err := r.workflowMembership(ctx, id)
	if err != nil {
		return task, err
	}
	if owner != "" && owner != id {
		return task, blocked("parent %s belongs to saved workflow %s", id, owner)
	}
	manual, err := r.manualTask(ctx, id)
	if err != nil {
		return task, err
	}
	if manual {
		return task, blocked("parent %s is manual", id)
	}
	return task, nil
}

func (r *workflowRead) checkWorkflowPlan(ctx context.Context, state *workflow, order []string) error {
	canonical := state.Order
	if state.Canonical != nil {
		canonical = state.Canonical
	}
	if !slices.Equal(canonical, order) {
		return blocked("subtask plan changed; restore its relations before resuming")
	}
	for i, sibling := range state.Order {
		if i == state.Index {
			continue
		}
		if i < state.Index {
			done, err := r.completedWork(ctx, sibling)
			if err != nil {
				return err
			}
			if !done {
				return blocked("previous child %s is not Done and merged", sibling)
			}
		} else {
			task, err := r.workflowTask(ctx, sibling)
			if err != nil {
				return err
			}
			if parked, ok := state.Parked[sibling]; ok {
				if task.Status != authorColumn {
					return blocked("parked child %s changed columns", sibling)
				}
				work, err := r.cardHistory(ctx, sibling)
				if err != nil {
					return err
				}
				if !work.enteredAt.Equal(parked.Visit) {
					return blocked("parked child %s changed visits", sibling)
				}
				continue
			}
			if task.Status != "backlog" {
				return blocked("later child %s must stay in Backlog", sibling)
			}
		}
	}
	return nil
}

// nextWorkflow selects FSM events from observations and proposes a durable
// state; only a caller that saves it with CAS may execute its new Move.
// An intent loaded from storage is never permission to repeat a PUT.
func nextWorkflow(ctx context.Context, state workflow, seen workflowObservation) (workflowDecision, error) {
	if state.Pending != nil {
		if seen.PendingStatus == state.Pending.From && seen.PendingVisit.Equal(state.Pending.Visit) {
			return workflowDecision{}, blocked("move of %s to %s was already attempted; verify its outcome and recover explicitly", state.Pending.Task, state.Pending.To)
		}
		state.Pending = nil // the move or a later column visit was observed
		return workflowDecision{State: state, Changed: true}, nil
	}
	claim := func(task, from, to string, visit time.Time) workflowDecision {
		move := &workflowMove{Task: task, From: from, To: to, Visit: visit}
		state.Pending = move
		return workflowDecision{State: state, Changed: true, Move: move}
	}
	if seen.ParentStatus == authorColumn {
		return claim(seen.ParentID, authorColumn, strandedColumn, seen.ParentVisit), nil
	}
	// Done means both the board status and qualifying merge were observed.
	if seen.ChildDone && state.Phase != childrenComplete {
		delete(state.Parked, state.Order[state.Index])
		state.Index++
		state.BacklogSince = seen.NextChildVisit
		event := advanceChildEvent
		if state.Index == len(state.Order) {
			event = finishChildrenEvent
		}
		phase, err := state.Phase.transition(ctx, event)
		if err != nil {
			return workflowDecision{}, err
		}
		state.Phase = phase
		return workflowDecision{State: state, Changed: true}, nil
	}
	switch state.Phase {
	case readyChild:
		if seen.ChildStatus == "backlog" && !seen.ChildVisit.Equal(state.BacklogSince) {
			return workflowDecision{}, blocked("child %s changed columns; retry it explicitly", state.Order[state.Index])
		}
		phase, err := state.Phase.transition(ctx, activateChildEvent)
		if err != nil {
			return workflowDecision{}, err
		}
		state.Phase = phase
		if seen.ChildStatus != "backlog" {
			return workflowDecision{State: state, Changed: true}, nil
		}
		return claim(state.Order[state.Index], "backlog", authorColumn, seen.ChildVisit), nil
	case awaitingChild:
		if seen.ChildStatus == "backlog" {
			return workflowDecision{}, blocked("child %s returned to Backlog; retry it explicitly", state.Order[state.Index])
		}
		return workflowDecision{}, nil
	case childrenComplete:
		return claim(seen.ParentID, strandedColumn, "done", seen.ParentVisit), nil
	default:
		return workflowDecision{}, fmt.Errorf("unknown workflow phase %q", state.Phase)
	}
}

// eligibleParent checks the parent and its direct child membership.
func (r *workflowRead) eligibleParent(ctx context.Context, id string, children []string) (workflowTask, error) {
	parent, err := r.workflowParentTask(ctx, id)
	if err != nil {
		return parent, err
	}
	if parent.Status != authorColumn && parent.Status != strandedColumn {
		return parent, blocked("parent %s is paused in %s", id, parent.Status)
	}
	if err := r.dependenciesReady(ctx, id); err != nil {
		return parent, err
	}
	rels, err := r.relations(ctx, id)
	if err != nil {
		return parent, err
	}
	if !slices.Equal(relationChildren(rels, id), children) {
		return parent, blocked("parent %s relations changed", id)
	}
	return parent, nil
}

// workflowParent runs state-only transitions until it holds or performs the
// child activation/final completion. Every iteration rereads durable state;
// retries and overlapping replicas use exactly the same transition table.
//
// The pass it runs on is reset in place after every board write and after a
// rate-limit wait. Before a write the manual label, status and column visit
// are re-read, along with the dependencies and the parent plan authorizing the move.
func (r *workflowRead) workflowParent(ctx context.Context, id string, children []string, dry bool) (cardResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	result := cardResult{skipped, id + ": sequential workflow"}
	children = slices.Clone(children)
	slices.Sort(children)
	for {
		parent, err := r.eligibleParent(ctx, id, children)
		if err != nil {
			return result, err
		}
		cm, state, err := loadWorkflow(ctx, r.stateMaps, id)
		if err != nil {
			return result, err
		}
		newPlan := state == nil
		startingParent := newPlan && parent.Status == authorColumn
		if newPlan {
			state = &workflow{Phase: readyChild}
			if !startingParent {
				state.Order, err = r.workflowOrder(ctx, id, children)
				if err != nil {
					return result, err
				}
			}
		}
		order := state.Order
		seen := workflowObservation{ParentID: id, ParentStatus: parent.Status}
		work, err := r.taskWork(ctx, id, r.flow.routes()[authorColumn])
		if err != nil {
			return result, err
		}
		seen.ParentVisit = work.enteredAt
		if state.Index < len(order) {
			child := order[state.Index]
			task, err := r.workflowTask(ctx, child)
			if err != nil {
				return result, err
			}
			seen.ChildStatus = task.Status
			work, err := r.taskWork(ctx, child, r.flow.routes()[authorColumn])
			if err != nil {
				return result, err
			}
			seen.ChildVisit = work.enteredAt
			if newPlan {
				state.BacklogSince = work.enteredAt
			}
			seen.ChildDone, err = r.completedWork(ctx, child)
			if err != nil {
				return result, err
			}
			if seen.ChildDone && state.Index+1 < len(order) {
				work, err := r.taskWork(ctx, order[state.Index+1], r.flow.routes()[authorColumn])
				if err != nil {
					return result, err
				}
				seen.NextChildVisit = work.enteredAt
			}
		}
		if state.Pending != nil {
			if state.Pending.Task == id {
				seen.PendingStatus, seen.PendingVisit = seen.ParentStatus, seen.ParentVisit
			} else if state.Index < len(order) && state.Pending.Task == order[state.Index] {
				seen.PendingStatus, seen.PendingVisit = seen.ChildStatus, seen.ChildVisit
			} else {
				return result, fmt.Errorf("workflow intent names a task other than its parent or current child")
			}
		}
		decision, err := r.flow.nextWorkflow(ctx, *state, seen)
		if err != nil {
			return result, err
		}
		// Check the whole plan once, at the point where it authorizes this
		// decision. A parent-start decision needs only the parent's visit;
		// its durable order is derived below from fresh pre-claim reads.
		plan := r
		var prepared *ticketMove
		if move := decision.Move; move != nil {
			check := r.revalidation()
			manual, err := check.manualTask(ctx, move.Task)
			if err != nil {
				return result, err
			}
			if manual {
				return result, blocked("%s requires manual work/approval (%s)", move.Task, manualLabel)
			}
			if err := check.dependenciesReady(ctx, move.Task); err != nil {
				return result, err
			}
			currentParent, err := check.eligibleParent(ctx, id, children)
			if err != nil {
				return result, err
			}
			if currentParent.Status != seen.ParentStatus {
				return result, errCardChanged
			}
			plan = check
		}
		// A resolved intent only clears the record of a previous PUT. The
		// next iteration checks the plan before advancing or writing again.
		if state.Pending == nil {
			currentOrder, err := plan.workflowOrder(ctx, id, children)
			if err != nil {
				return result, err
			}
			if startingParent {
				if len(currentOrder) == 0 {
					return result, blocked("parent %s has no subtasks", id)
				}
				first, err := plan.cardHistory(ctx, currentOrder[0])
				if err != nil {
					return result, err
				}
				state.Order, state.BacklogSince = currentOrder, first.enteredAt
				decision.State.Order, decision.State.BacklogSince = state.Order, state.BacklogSince
			}
			if err := plan.checkWorkflowPlan(ctx, state, currentOrder); err != nil {
				return result, err
			}
		}
		if !decision.Changed {
			return result, nil
		}
		if move := decision.Move; move != nil {
			event := "child-queued"
			if move.Task == id {
				event = "parent-started"
				if move.To == "done" {
					event = "parent-completed"
				}
			}
			prepared, err = r.prepareMove(ctx, move.Task, move.From, event, move.Visit)
			if err != nil {
				return result, err
			}
		}
		if !r.fresh() {
			r.reset()
			continue
		}
		if dry {
			return cardResult{skipped, id + ": sequential workflow [dry-run]"}, nil
		}
		if err := saveState(ctx, r.stateMaps, cm, id, &decision.State); err != nil {
			return result, err
		}
		if prepared == nil {
			continue
		}
		ok, err := r.applyMove(ctx, prepared, false)
		if err != nil {
			if !prepared.attempted {
				// Only undo our own claim, and only when PUT was never reached.
				// A competing writer wins the CAS; its state is never overwritten.
				if restoreErr := saveState(ctx, r.stateMaps, cm, id, state); restoreErr != nil {
					return result, errors.Join(err, restoreErr)
				}
			}
			return result, err
		}
		if !ok {
			return result, errCardChanged
		}
		move := decision.Move
		if move.To == "done" {
			return cardResult{completed, id + ": all subtasks Done and merged"}, nil
		}
		if move.Task != id {
			return cardResult{redispatched, id + ": activated " + move.Task}, nil
		}
		r.reset()
	}
}

// workflowGate checks eligibility from a fresh pass. Stage admission uses
// settledGate on its own pass to reuse the same labels for routing.
func (d *projectDispatcher) workflowGate(ctx context.Context, id string) error {
	return d.readWorkflow().settledGate(ctx, id)
}

// settledGate is gate, repeated from a reset pass whenever a rate-limit wait
// interleaved the check. The pass ends holding the facts the verdict used.
func (r *workflowRead) settledGate(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		err := r.gate(ctx, id)
		if err != nil || r.fresh() {
			return err
		}
		r.reset()
	}
}

func (r *workflowRead) gate(ctx context.Context, id string) error {
	manual, err := r.manualTask(ctx, id)
	if err != nil {
		return err
	}
	if manual {
		return blocked("%s requires manual work/approval (%s)", id, manualLabel)
	}
	if err := r.requireYieldedDependency(ctx, id); err != nil {
		return err
	}
	if err := r.dependenciesReady(ctx, id); err != nil {
		return err
	}
	rels, err := r.relations(ctx, id)
	if err != nil {
		return err
	}
	var parent string
	for _, rel := range rels {
		if rel.Type != "subtask" {
			continue
		}
		if rel.Source == id {
			return blocked("parent %s cannot run a worker stage", id)
		}
		if rel.Target == id {
			if parent != "" && parent != rel.Source {
				return blocked("shared subtask %s", id)
			}
			parent = rel.Source
		}
	}
	savedParent, err := r.workflowMembership(ctx, id)
	if err != nil {
		return err
	}
	if savedParent == id {
		return blocked("parent %s cannot run a worker stage", id)
	}
	if savedParent != "" && savedParent != parent {
		return blocked("saved subtask %s was detached from parent %s", id, savedParent)
	}
	if parent == "" {
		return nil
	}
	task, err := r.workflowParentTask(ctx, parent)
	if err != nil {
		return err
	}
	if task.Status != strandedColumn {
		return blocked("parent %s is not In Progress", parent)
	}
	_, state, err := loadWorkflow(ctx, r.stateMaps, parent)
	if err != nil {
		return err
	}
	if state == nil || state.Index >= len(state.Order) || state.Order[state.Index] != id {
		return blocked("%s is not the selected child of %s", id, parent)
	}
	rels, err = r.relations(ctx, parent)
	if err != nil {
		return err
	}
	order, err := r.workflowOrder(ctx, parent, relationChildren(rels, parent))
	if err != nil {
		return err
	}
	if err := r.checkWorkflowPlan(ctx, state, order); err != nil {
		return err
	}
	return r.dependenciesReady(ctx, parent)
}

// Membership survives relation deletion. Without this lookup, detaching a
// queued child would turn it into unrestricted standalone work.
func (d *dispatcher) workflowMembership(ctx context.Context, id string) (string, error) {
	cm, _, err := loadWorkflow(ctx, d.stateMaps, id)
	if err != nil {
		return "", err
	}
	var parent string
	for owner, raw := range cm.Data {
		var state workflow
		if err := json.Unmarshal([]byte(raw), &state); err != nil {
			return "", err
		}
		if owner != id && !slices.Contains(state.Order, id) {
			continue
		}
		if parent != "" && parent != owner {
			return "", blocked("task %s belongs to multiple saved workflows", id)
		}
		parent = owner
	}
	return parent, nil
}
