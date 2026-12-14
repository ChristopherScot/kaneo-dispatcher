package main

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ChristopherScot/kaneo-dispatcher/internal/protocol"
)

func TestWorkerDiscoveredDependency(t *testing.T) {
	for _, scenario := range []string{"sibling", "cycle", "parent", "external", "existing-edge", "proposal-reuse", "proposal-lost-create"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			f := workflowFixture(t)
			children := []string{"a", "b", "c"}
			if scenario == "cycle" {
				f.kaneo.relations = append(f.kaneo.relations, taskRelation{"a", "b", "blocks"}, taskRelation{"b", "c", "blocks"})
			}
			step := func() {
				t.Helper()
				if _, err := f.d.readWorkflow().workflowParent(ctx, "parent", children, false); err != nil {
					t.Fatal(err)
				}
			}
			step()
			f.kaneo.tasks["a"]["status"] = "in-review"
			st := routes["in-review"]
			work, err := f.d.taskWork(ctx, "a", st)
			if err != nil {
				t.Fatal(err)
			}
			// Model a running tester. Issuance and prompt freeze have their own tests.
			cm, err := f.d.commandStore(ctx)
			if err != nil {
				t.Fatal(err)
			}
			payload := `{"task":{"id":"a","projectId":"proj"},"stage":"test","repo":"TestOwner/testrepo","dependencyInstructions":"enabled","allowPrerequisiteProposal":true}`
			command := workerCommand{Project: "proj", Flow: "default", FlowVersion: currentFlowVersion, Repo: "TestOwner/testrepo", ID: "run-a", Backend: jobBackend, Stage: "test", Phase: "running", Column: "in-review", Visit: work.enteredAt, Prompt: &commandPrompt{Payload: payload, Digest: digest(payload)}}
			if err := f.d.saveCommandRecord(ctx, cm, "a", &command); err != nil {
				t.Fatal(err)
			}
			target := "c"
			switch scenario {
			case "parent":
				target = "parent"
			case "external":
				target = "external"
			}
			report := workerReport{Task: "a", Command: "run-a", Event: "test-dependency", Dependency: &protocol.Dependency{Task: target, Reason: "integration needs the prerequisite"}}
			if strings.HasPrefix(scenario, "proposal-") {
				report.Dependency = &protocol.Dependency{Task: proposalTask, Reason: "Verify retained logs\nRun a disposable Job and query for its first line after deletion."}
				if scenario == "proposal-reuse" {
					target = "external"
					f.kaneo.secondPageTask = target
					f.kaneo.tasks[target]["title"] = " VERIFY  retained logs "
				} else {
					target = "new-task"
					f.kaneo.loseCreateReply = true
				}
			}
			if scenario == "existing-edge" {
				f.kaneo.relations = append(f.kaneo.relations, taskRelation{target, "a", "blocks"})
			}
			if err := f.d.acceptReport(ctx, report); err != nil {
				t.Fatal(err)
			}
			recover := func() {
				t.Helper()
				out := sweep{}
				if err := f.d.recoverCommands(ctx, &out); err != nil || len(out.errors) > 0 {
					t.Fatalf("recover %v %v", err, out.errors)
				}
			}
			job := testLaunch(t, "a").render(&command)
			job.Namespace = testNamespace
			if err := f.cluster.Tracker().Add(job); err != nil {
				t.Fatal(err)
			}
			recover()
			if f.kaneo.tasks["a"]["status"] != "in-review" {
				t.Fatal("moved while tester Job is still running")
			}
			cm, err = f.d.commandStore(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.d.stageAvailable(ctx, cm, "other", "test"); !errors.Is(err, errStageBusy) {
				t.Fatalf("yielding tester lost its stage before the Job exited: %v", err)
			}
			f.finishJobDelete(job.Name)
			if scenario == "proposal-lost-create" {
				var failed sweep
				if err := f.d.recoverCommands(ctx, &failed); err != nil || len(failed.errors) != 1 || f.kaneo.createAttempts != 1 {
					t.Fatalf("uncertain create: %v %+v", err, failed)
				}
			}
			recover()
			if err := f.d.acceptReport(ctx, report); err != nil {
				t.Fatalf("lost receipt replay: %v", err)
			}
			edge := taskRelation{target, "a", "blocks"}
			if scenario == "cycle" || scenario == "parent" {
				cm, _ := f.d.commandStore(ctx)
				cmd, _ := readCommand(cm, "a")
				if f.kaneo.tasks["a"]["status"] != "needs-human-review" || slices.Contains(f.kaneo.relations, edge) || cmd.Phase != "finished" {
					t.Fatalf("unsafe hold: %+v", cmd)
				}
				if scenario == "cycle" && !strings.Contains(cmd.Handoff.Hold, "#2 → #4 → #3 → #2") {
					t.Fatal(cmd.Handoff.Hold)
				}
				return
			}
			if f.kaneo.tasks["a"]["status"] != "to-do" || !slices.Contains(f.kaneo.relations, edge) {
				t.Fatalf("handoff not applied: %v %v", f.kaneo.tasks["a"], f.kaneo.relations)
			}
			if strings.HasPrefix(scenario, "proposal-") {
				if f.kaneo.tasks[target]["status"] != "to-do" || !slices.Contains(f.kaneo.labels[target], "repo:testrepo") || f.kaneo.tasks["b"]["status"] != "backlog" {
					t.Fatalf("prerequisite was not queued correctly: %v", f.kaneo.tasks)
				}
				var queue []queuedCard
				var out sweep
				if err := f.d.collect(ctx, true, &out, &queue); err != nil || len(queue) != 1 || queue[0].card.ID != target {
					t.Fatalf("expected only prerequisite in queue: %+v %+v %v", queue, out, err)
				}
				wantCreates := 0
				if scenario == "proposal-lost-create" {
					wantCreates = 1
				}
				if f.kaneo.createAttempts != wantCreates {
					t.Fatalf("create attempts %d, want %d", f.kaneo.createAttempts, wantCreates)
				}
			}
			if scenario == "external" && f.kaneo.tasks[target]["status"] != "to-do" {
				t.Fatal("known standalone prerequisite stranded in backlog")
			}
			if scenario == "external" || strings.HasPrefix(scenario, "proposal-") {
				f.kaneo.relations = slices.DeleteFunc(f.kaneo.relations, func(rel taskRelation) bool { return rel == edge })
			} else {
				step()
				if f.kaneo.tasks["c"]["status"] != "to-do" || f.kaneo.tasks["b"]["status"] != "backlog" {
					t.Fatal("did not prioritize just the prerequisite")
				}
			}
			assertBlocked := func() {
				t.Helper()
				if err := f.d.workflowGate(ctx, "a"); !errors.Is(err, errWorkflowBlocked) {
					t.Fatalf("premature resume: %v", err)
				}
			}
			assertBlocked()
			f.kaneo.tasks[target]["status"] = "done"
			assertBlocked()
			f.mergeTask(target, "main")
			step()
			if err := f.d.workflowGate(ctx, "a"); err != nil {
				t.Fatalf("resume: %v", err)
			}
		})
	}
}
