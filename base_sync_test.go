package main

import (
	"strings"
	"testing"
)

// The first real defect already used an allowance. A stale or conflicting
// branch must reach the author before missing CI can block it, including
// when a local failure requires the dispatcher to retry the move.
func TestBaseRepairAndRetest(t *testing.T) {
	f := newFixture(t)
	f.stale("in-review")
	f.kaneo.activity["t1"] = append(f.kaneo.activity["t1"], map[string]string{"type": "comment", "content": reworkHeadline + ": genuine defect"})
	f.github.behind = 1
	work, _ := f.d.taskWork(t.Context(), "t1", routes["in-review"])
	// Simulate a previously claimed move: applying another is refused before
	// the PUT. Recover the claim as an operator would, then retry this command.
	f.saveRecord(moveKey("t1"), &workflowMove{Task: "t1", From: "in-review", To: "to-do", Visit: work.enteredAt})
	issue := func() {
		t.Helper()
		if _, err := f.d.issueCommand(t.Context(), "t1", "TestOwner/testrepo", "in-review", routes["in-review"], work, sessionBackend); err == nil {
			t.Fatal("stale head issued to tester")
		}
	}
	issue()
	read := func() *workerCommand {
		t.Helper()
		cm, err := f.d.commandStore(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		cmd, err := readCommand(cm, "t1")
		if err != nil || cmd == nil {
			t.Fatalf("command: %v %v", cmd, err)
		}
		return cmd
	}
	pending := read()
	if pending.Phase != basePending || pending.BaseSync != nil {
		t.Fatalf("failed move consumed a base update: %+v", pending)
	}
	f.saveRecord(moveKey("t1"), &workflowMove{})
	issue()
	repaired := read()
	if repaired.ID != pending.ID || repaired.Outcome != "base-sync-needed" || repaired.BaseSync.Attempts != 1 || f.kaneo.tasks["t1"]["status"] != "to-do" {
		t.Fatalf("repair receipt: %+v", repaired)
	}
	author := commandFor(t, f, "to-do")
	p := reviewPayload(t, author.Prompt)
	if p.RequiredBase != "base-sha" || p.Mode != "resume" || p.Reworks != 1 || !strings.Contains(p.Instructions, "Resolve only") {
		t.Fatalf("wrong repair prompt: %+v", p)
	}
	if got := reportTo(t, f, author, "author-started"); got != 200 {
		t.Fatalf("author start %d", got)
	}
	f.github.prs["TestOwner:fix/t1"] = openPR("repaired")
	f.github.behind = 0
	if got := reportTo(t, f, author, "author-succeeded"); got != 200 {
		t.Fatalf("author finish %d", got)
	}
	test := read()
	if test.Stage != "test" || test.Verification == nil || test.Verification.Head != "repaired" {
		t.Fatalf("stale test receipt: %+v", test.Verification)
	}
}

// A moving base must not authorize even a replay of the previous merge RPC.
func TestBaseMovesDuringMerge(t *testing.T) {
	for _, authorized := range []bool{false, true} {
		f := newFixture(t)
		f.stale("mergeable")
		pr := f.github.prs["TestOwner:fix/t1"][0]
		pr["base"] = map[string]any{"ref": "main", "repo": map[string]string{"full_name": "TestOwner/testrepo"}}
		c := commandFor(t, f, "mergeable")
		if got := reportTo(t, f, c, "merge-started"); got != 200 {
			t.Fatal(got)
		}
		r := workerReport{Task: "t1", Command: c.ID, Event: "merge-authorize", PR: 1, SHA: "abc"}
		if authorized {
			if err := f.d.acceptReport(t.Context(), r); err != nil {
				t.Fatal(err)
			}
		}
		f.github.behind = 1
		if err := f.d.acceptReport(t.Context(), r); err == nil {
			t.Fatal("granted authorization on stale base")
		}
		want := "to-do"
		if authorized {
			want = "mergeable"
		}
		if got := f.kaneo.tasks["t1"]["status"]; got != want {
			t.Fatalf("authorized=%v: %s", authorized, got)
		}
	}
}

// A declined move leaves the previous head recorded. Retry must observe
// a branch repaired in the meantime, without promoting a failed test receipt.
func TestPendingRepairRefreshesBranch(t *testing.T) {
	for _, column := range []string{"in-review", "mergeable"} {
		t.Run(column, func(t *testing.T) {
			f := newFixture(t)
			f.stale(column)
			work, err := f.d.taskWork(t.Context(), "t1", routes[column])
			if err != nil {
				t.Fatal(err)
			}
			previous := &workerCommand{ID: "failed-test", Repo: "TestOwner/testrepo", Project: "proj", Flow: "default", FlowVersion: 1, Column: column, Visit: work.enteredAt, Phase: "finished", Outcome: "test-failed", Stage: "test", Verification: &verification{PR: 1, Repo: "TestOwner/testrepo", Head: "abc"}}
			f.saveRecord("t1", previous)
			f.saveRecord(moveKey("t1"), &workflowMove{Task: "t1", From: column, To: "to-do", Visit: work.enteredAt})
			f.github.behind = 1
			issue := func() (*workerCommand, error) {
				return f.d.issueCommand(t.Context(), "t1", previous.Repo, column, routes[column], work, sessionBackend)
			}
			if _, err := issue(); err == nil {
				t.Fatal("expected deferred move")
			}
			f.saveRecord(moveKey("t1"), &workflowMove{})
			f.github.behind = 0
			if column == "in-review" {
				f.github.prs["TestOwner:fix/t1"] = openPR("fresh")
				cmd, err := issue()
				if err != nil || cmd.Verification.Head != "fresh" || cmd.BaseSync != nil {
					t.Fatalf("fresh repair retry: %v, %v", cmd, err)
				}
			} else {
				if _, err := issue(); err == nil || !strings.Contains(err.Error(), "no passing test receipt") {
					t.Fatalf("failed receipt accepted: %v", err)
				}
			}
		})
	}
}

func TestBaseRepairBudgetIsIndependentOfDefectBudget(t *testing.T) {
	f := newFixture(t)
	f.stale("in-review")
	f.github.behind = 1
	work, err := f.d.taskWork(t.Context(), "t1", routes["in-review"])
	if err != nil {
		t.Fatal(err)
	}
	previous := &workerCommand{ID: "previous", Repo: "TestOwner/testrepo", Project: "proj", Flow: "default", FlowVersion: 1, Column: "in-review", Visit: work.enteredAt, Phase: "finished", Outcome: "author-succeeded", Stage: "author", BaseSync: &baseSync{PR: 1, Head: "previous-head", Attempts: 2}}
	f.saveRecord("t1", previous)
	_, err = f.d.issueCommand(t.Context(), "t1", previous.Repo, "in-review", routes["in-review"], work, sessionBackend)
	if err == nil || !strings.Contains(err.Error(), "Two automatic base updates") || f.kaneo.tasks["t1"]["status"] != "needs-human-review" {
		t.Fatalf("repair limit not honored: %v", err)
	}
}
