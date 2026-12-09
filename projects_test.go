package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

func TestProjectConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name, list, legacy string
		count              int
	}{
		{"legacy", "", "one", 1},
		{"list and default flow", `[{"id":"one"},{"id":"two","flow":"default"}]`, "", 2},
		{"missing", "", "", 0}, {"both", `[{"id":"one"}]`, "one", 0},
		{"empty", `[]`, "", 0}, {"null", `null`, "", 0},
		{"empty ID", `[{"flow":"default"}]`, "", 0},
		{"whitespace ID", `[{"id":" one "}]`, "", 0},
		{"duplicates", `[{"id":"one"},{"id":"one"}]`, "", 0},
		{"unknown field", `[{"id":"one","flows":"default"}]`, "", 0},
		{"unknown flow", `[{"id":"one","flow":"custom"}]`, "", 0},
		{"wrong shape", `"one,two"`, "", 0}, {"trailing", `[{"id":"one"}] []`, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			projects, err := parseProjects(tc.list, tc.legacy)
			if tc.count == 0 {
				if err == nil {
					t.Fatal("invalid configuration accepted")
				}
				return
			}
			if err != nil || len(projects) != tc.count {
				t.Fatalf("projects=%v err=%v", projects, err)
			}
			for _, p := range projects {
				if p.Flow != "default" {
					t.Fatalf("flow=%s", p.Flow)
				}
			}
		})
	}
}

func (f *fixture) addProject(id string) *projectDispatcher {
	f.t.Helper()
	config := projectConfig{ID: id, Flow: "default"}
	f.d.projects = append(f.d.projects, config)
	scope, err := f.d.dispatcher.projectScope(config)
	if err != nil {
		f.t.Fatal(err)
	}
	return scope
}

func (f *fixture) enqueueProject(project, id, column, priority string, entered time.Time) {
	f.t.Helper()
	f.enqueue(id, column, priority, entered)
	f.kaneo.tasks[id]["projectId"] = project
}

func TestProjectsSharePriorityFIFOAndIgnoreUnlistedBoards(t *testing.T) {
	f := newFixture(t)
	f.addProject("second")
	base := time.Now().Add(-time.Hour)
	f.enqueueProject("proj", "low-first-board", authorColumn, "low", base)
	f.enqueueProject("second", "urgent-second-board", authorColumn, "urgent", base.Add(time.Minute))
	f.enqueueProject("proj", "high-later", authorColumn, "high", base.Add(time.Minute))
	f.enqueueProject("second", "high-older", authorColumn, "high", base)
	f.enqueueProject("unlisted", "urgent-unlisted", authorColumn, "urgent", base.Add(-time.Hour))
	want := []string{"urgent-second-board", "high-older", "high-later", "low-first-board"}
	for i, id := range want {
		if i == 0 {
			f.signed("/", move("urgent-unlisted", authorColumn))
		} else {
			f.reconcile(false)
		}
		launches := f.pods.launches()
		if len(launches) != i+1 || launches[i].argv[4] != id {
			t.Fatalf("launches=%v want next %s", launches, id)
		}
		cm, err := f.d.commandStore(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		cmd, err := readCommand(cm, id)
		if err != nil || cmd == nil {
			t.Fatalf("command=%v err=%v", cmd, err)
		}
		var payload promptPayload
		if err := json.Unmarshal([]byte(cmd.Prompt.Payload), &payload); err != nil {
			t.Fatal(err)
		}
		if cmd.Project != f.kaneo.tasks[id]["projectId"] || payload.Task.Project != cmd.Project || cmd.Flow != "default" || cmd.FlowVersion != currentFlowVersion {
			t.Fatalf("wrong execution scope: %+v", cmd)
		}
		// A second sweep cannot bypass the shared reservation with another board.
		f.reconcile(false)
		if len(f.pods.launches()) != i+1 {
			t.Fatal("project bypassed shared reservation")
		}
		f.finishQueued(id)
	}
	f.reconcile(false)
	if len(f.pods.launches()) != len(want) {
		t.Fatal("unlisted project launched")
	}
}

func TestProjectErrorsLeaveOtherProjectsEligible(t *testing.T) {
	for _, fault := range []string{"unreadable board", "missing column", "duplicate column", "bad card"} {
		t.Run(fault, func(t *testing.T) {
			f := newFixture(t)
			f.addProject("second")
			f.enqueueProject("proj", "bad", authorColumn, "urgent", time.Now().Add(-time.Hour))
			f.enqueueProject("second", "good", authorColumn, "low", time.Now().Add(-time.Minute))
			switch fault {
			case "unreadable board":
				f.kaneo.boardErrors = map[string]int{"proj": http.StatusNotFound}
			case "missing column":
				f.kaneo.boards = map[string]any{"proj": map[string]any{"data": map[string]any{"columns": []map[string]any{{"slug": "to-do"}}}}}
			case "duplicate column":
				b := boardWith(authorColumn, "bad", "bad", ago(time.Hour))
				data := b["data"].(map[string]any)
				data["columns"] = append(data["columns"].([]map[string]any), map[string]any{"slug": "to-do"})
				f.kaneo.boards = map[string]any{"proj": b}
			case "bad card":
				f.kaneo.activity["bad"][0]["createdAt"] = "invalid"
			}
			result := f.reconcile(false)
			if len(result.errors) != 1 || !strings.HasPrefix(result.errors[0], "proj:") {
				t.Fatalf("errors=%v", result.errors)
			}
			launches := f.pods.launches()
			if len(launches) != 1 || launches[0].argv[4] != "good" {
				t.Fatalf("healthy project stalled: %v", launches)
			}
		})
	}
}

// Force both issuers to observe the same command-store version before either
// writes it. The real CAS retry must still admit only one shared stage claim.
type projectReadBarrier struct {
	typedcorev1.ConfigMapInterface
	mu      sync.Mutex
	reads   int
	ready   chan struct{}
	release chan struct{}
}

func (b *projectReadBarrier) Get(ctx context.Context, name string, options metav1.GetOptions) (*corev1.ConfigMap, error) {
	cm, err := b.ConfigMapInterface.Get(ctx, name, options)
	if name != commandMap {
		return cm, err
	}
	b.mu.Lock()
	b.reads++
	n := b.reads
	b.mu.Unlock()
	if n <= 2 {
		b.ready <- struct{}{}
		select {
		case <-b.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return cm, err
}
func TestConcurrentProjectIssuanceHasOneSharedWinner(t *testing.T) {
	f := newFixture(t)
	second := f.addProject("second")
	base := time.Now().Add(-time.Hour)
	f.enqueueProject("proj", "a", authorColumn, "high", base)
	f.enqueueProject("second", "b", authorColumn, "high", base)
	barrier := &projectReadBarrier{ConfigMapInterface: f.d.stateMaps, ready: make(chan struct{}, 2), release: make(chan struct{})}
	f.d.stateMaps = barrier
	type result struct {
		id      string
		command *workerCommand
		err     error
	}
	results := make(chan result, 2)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, item := range []struct {
		id    string
		scope *projectDispatcher
	}{{"a", f.d}, {"b", second}} {
		go func() {
			cmd, err := item.scope.issueCommand(ctx, item.id, "TestOwner/testrepo", authorColumn, routes[authorColumn], workState{enteredAt: base}, sessionBackend)
			results <- result{item.id, cmd, err}
		}()
	}
	for range 2 {
		select {
		case <-barrier.ready:
		case <-ctx.Done():
			t.Fatal("issuers did not reach shared barrier")
		}
	}
	close(barrier.release)
	wins := 0
	for range 2 {
		r := <-results
		if r.err == nil {
			wins++
			if r.command.Project != f.kaneo.tasks[r.id]["projectId"] {
				t.Fatal("winner inherited another project's identity")
			}
		} else if !errors.Is(r.err, errPodBusy) {
			t.Fatalf("unexpected loser error: %v", r.err)
		}
	}
	if wins != 1 {
		t.Fatalf("winners=%d", wins)
	}
}

func TestProjectMoveRejectsLaunchAndReport(t *testing.T) {
	t.Run("during wake", func(t *testing.T) {
		f := newFixture(t)
		f.addProject("second")
		f.enqueue("t1", authorColumn, "high", time.Now().Add(-time.Hour))
		f.d.wake = func(context.Context) error {
			f.kaneo.mu.Lock()
			defer f.kaneo.mu.Unlock()
			f.kaneo.tasks["t1"]["projectId"] = "second"
			return nil
		}
		f.reconcile(false)
		f.wantNoLaunch()
	})
	t.Run("during execution", func(t *testing.T) {
		f := newFixture(t)
		f.addProject("second")
		f.stale(authorColumn)
		cmd := commandFor(t, f, authorColumn)
		f.kaneo.tasks["t1"]["projectId"] = "second"
		if got := reportTo(t, f, cmd, "author-started"); got != http.StatusConflict || f.kaneo.puts != 0 {
			t.Fatalf("cross-project report: status=%d puts=%d", got, f.kaneo.puts)
		}
	})
}

func TestRemovedProjectCommandFinishesWithoutSchedulingNextStage(t *testing.T) {
	f := newFixture(t)
	second := f.addProject("second")
	f.stale(authorColumn)
	f.kaneo.board = nil
	cmd := commandFor(t, f, authorColumn)
	f.d.projects = []projectConfig{{ID: second.project, Flow: "default"}}
	f.enqueueProject("second", "waiting", authorColumn, "urgent", time.Now().Add(-time.Hour))
	f.reconcile(false)
	f.wantNoLaunch() // Removal cannot release an issued command's stage reservation.
	f.kaneo.tasks["waiting"]["status"] = "backlog"
	if got := reportTo(t, f, cmd, "author-started"); got != 200 {
		t.Fatalf("start=%d", got)
	}
	f.github.prs["TestOwner:fix/t1"] = openPR("abc")
	if got := reportTo(t, f, cmd, "author-succeeded"); got != 200 {
		t.Fatalf("completion=%d", got)
	}
	if f.kaneo.tasks["t1"]["status"] != "in-review" {
		t.Fatal("wrong completion column")
	}
	f.wantNoLaunch()
}

func TestLegacyCommandIdentitySurvivesCompletion(t *testing.T) {
	f := newFixture(t)
	f.stale(authorColumn)
	cmd := commandFor(t, f, authorColumn)
	if err := f.d.acceptReport(t.Context(), workerReport{Task: "t1", Command: cmd.ID, Event: "author-started", PromptDigest: cmd.Prompt.Digest}); err != nil {
		t.Fatal(err)
	}
	cm, err := f.d.commandStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	cmd, err = readCommand(cm, "t1")
	if err != nil {
		t.Fatal(err)
	}
	cmd.Project, cmd.Flow, cmd.FlowVersion = "", "", 0
	if err := f.d.saveCommandRecord(t.Context(), cm, "t1", cmd); err != nil {
		t.Fatal(err)
	}
	if err := f.d.acceptReport(t.Context(), workerReport{Task: "t1", Command: cmd.ID, Event: "author-succeeded"}); err != nil {
		t.Fatal(err)
	}
	cm, err = f.d.commandStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	saved, err := readCommand(cm, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if saved.Project != "proj" || saved.Flow != "default" || saved.FlowVersion != 1 || saved.Prompt.Payload != "" {
		t.Fatalf("lost migrated identity: %+v", saved)
	}
	if err := f.d.acceptReport(t.Context(), workerReport{Task: "t1", Command: cmd.ID, Event: "note", Message: "completion details"}); err != nil {
		t.Fatal(err)
	}
	if len(f.kaneo.artifacts) != 1 || f.kaneo.artifacts[0] != "t1" {
		t.Fatalf("artifacts=%v", f.kaneo.artifacts)
	}
}

func TestCommandIdentityFailsClosed(t *testing.T) {
	f := newFixture(t)
	f.stale(authorColumn)
	cmd := commandFor(t, f, authorColumn)
	for _, change := range []string{"missing legacy payload", "corrupted legacy digest", "wrong task", "partial identity", "unknown revision", "conflicting prompt"} {
		t.Run(change, func(t *testing.T) {
			copy := *cmd
			prompt := *cmd.Prompt
			copy.Prompt = &prompt
			switch change {
			case "missing legacy payload":
				copy.Project, copy.Flow, copy.FlowVersion = "", "", 0
				prompt.Payload = ""
			case "corrupted legacy digest":
				copy.Project, copy.Flow, copy.FlowVersion = "", "", 0
				prompt.Digest = "bad"
			case "wrong task":
				copy.Project, copy.Flow, copy.FlowVersion = "", "", 0
			case "partial identity":
				copy.Flow = ""
			case "unknown revision":
				copy.FlowVersion = currentFlowVersion + 1
			case "conflicting prompt":
				copy.Project = "second"
			}
			id := "t1"
			if change == "wrong task" {
				id = "another"
			}
			if _, err := f.d.dispatcher.commandScope(id, &copy); err == nil {
				t.Fatal("untrusted command identity accepted")
			}
		})
	}
}

func TestCrossProjectRelationsCannotActivateWork(t *testing.T) {
	for _, relation := range []string{"subtask", "blocks"} {
		t.Run(relation, func(t *testing.T) {
			f := workflowFixture(t)
			f.addProject("second")
			if relation == "subtask" {
				f.kaneo.tasks["a"]["projectId"] = "second"
				if _, err := f.d.workflowParent(t.Context(), f.d.readWorkflow(), "parent", []string{"a", "b", "c"}, false); err == nil {
					t.Fatal("cross-project child activated")
				}
			} else {
				f.kaneo.tasks["external"]["projectId"] = "second"
				f.mergeTask("external", "main")
				f.kaneo.relations = append(f.kaneo.relations, taskRelation{"external", "parent", "blocks"})
				if _, err := f.d.workflowParent(t.Context(), f.d.readWorkflow(), "parent", []string{"a", "b", "c"}, false); err == nil {
					t.Fatal("cross-project dependency accepted")
				}
			}
			if f.kaneo.puts != 0 {
				t.Fatal("cross-project plan changed a board")
			}
		})
	}
}
