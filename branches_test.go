package main

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// readableTask is t1 as a card whose ticket a human reads as CLA-32: the
// raw ID and the ticket ID differ, so a test can tell which one named the
// branch.
func (f *fixture) readableTask(column string) {
	f.t.Helper()
	f.stale(column)
	f.kaneo.projectSlug = "CLA"
	f.kaneo.tasks["t1"]["number"] = 32
	f.kaneo.tasks["t1"]["title"] = "Use readable branch names: durable refs!"
}

const readableBranch = "fix/CLA-32-use-readable-branch-names-durable-refs"

func TestNewTaskBranchNamesTheTicketAndSurvivesTitleEdits(t *testing.T) {
	f := newFixture(t)
	f.readableTask("to-do")
	author := commandFor(t, f, "to-do")
	if got := reviewPayload(t, author.Prompt).Branch; got != readableBranch {
		t.Fatalf("branch = %q, want %q", got, readableBranch)
	}
	if !slices.ContainsFunc(f.github.calls(), func(call string) bool { return strings.Contains(call, "/pulls?") && strings.Contains(call, "head=TestOwner%3Afix%2FCLA-32-") }) {
		t.Errorf("PR lookup did not use the ticket branch: %v", f.github.calls())
	}
	// The title changes; the branch the author pushed to must not.
	f.kaneo.tasks["t1"]["title"] = "Renamed after the author started"
	f.stale("in-review")
	f.kaneo.tasks["t1"]["number"] = 32
	pr := openPR("abc")[0]
	pr["head"].(map[string]any)["ref"] = readableBranch
	f.github.prs["TestOwner:"+readableBranch] = []map[string]any{pr}
	delete(f.github.prs, "TestOwner:fix/t1")
	test := commandFor(t, f, "in-review")
	if p := reviewPayload(t, test.Prompt); p.Branch != readableBranch || p.PR != 1 {
		t.Fatalf("test command on %q with PR %d, want the recorded %s and its PR", p.Branch, p.PR, readableBranch)
	}
}

// Work that began before branches were recorded lives on fix/<task-id>. The
// first command after the upgrade must resume it there, whether a PR is open
// or only pushed commits exist, and record that name so nothing later renames it.
func TestLegacyTaskBranchIsResumedNotRenamed(t *testing.T) {
	for _, state := range []string{"open", "closed"} {
		t.Run(state+" PR", func(t *testing.T) {
			f := newFixture(t)
			f.readableTask("to-do")
			pr := openPR("abc")[0]
			pr["state"] = state
			f.github.prs["TestOwner:fix/t1"] = []map[string]any{pr}
			command := commandFor(t, f, "to-do")
			if p := reviewPayload(t, command.Prompt); p.Branch != "fix/t1" || command.Prompt.Template != "resume" {
				t.Fatalf("legacy work got %s on %q, want resume on fix/t1", command.Prompt.Template, p.Branch)
			}
			if branch, err := f.d.taskBranch(t.Context(), "t1"); err != nil || branch != "fix/t1" {
				t.Fatalf("recorded branch = %q, %v; want fix/t1", branch, err)
			}
		})
	}
}

// Completion follows the recorded branch: a merge there finishes the card,
// and an unmerged PR on the legacy name no longer says anything about it.
func TestMergedRecordedBranchCompletesTheCard(t *testing.T) {
	f := newFixture(t)
	f.readableTask("in-review")
	if _, err := f.d.recordBranch(t.Context(), "t1", readableBranch); err != nil {
		t.Fatal(err)
	}
	f.github.prs["TestOwner:"+readableBranch] = []map[string]any{{"merged_at": "2026-11-01T00:00:00Z", "number": 7, "base": map[string]any{"ref": "main", "repo": map[string]string{"full_name": "TestOwner/testrepo"}}, "head": map[string]any{"sha": "abc", "ref": readableBranch, "repo": map[string]string{"full_name": "TestOwner/testrepo"}}}}
	s := f.reconcile(false)
	if len(s.completed) != 1 || !strings.Contains(s.completed[0], "PR #7 merged") || f.kaneo.tasks["t1"]["status"] != "done" {
		t.Fatalf("sweep = %+v, status = %v; want the recorded branch's merge to complete the card", s, f.kaneo.tasks["t1"]["status"])
	}
	f.wantNoLaunch()
}

func TestBranchSlugIsShortAndGitSafe(t *testing.T) {
	for title, want := range map[string]string{
		"Use readable branch names: durable refs!": "use-readable-branch-names-durable-refs",
		"  --Fix (the) Thing--  ":                  "fix-the-thing",
		"Ünïcödé only ✓":                           "n-c-d-only",
		"!!!":                                      "",
		"a-very-long-title-that-keeps-going-past-the-limit-of-forty": "a-very-long-title-that-keeps-going-past",
		"supercalifragilisticexpialidociousandthensomemoreletters": "supercalifragilisticexpialidociousandthe",
	} {
		if got := branchSlug(title); got != want {
			t.Errorf("branchSlug(%q) = %q, want %q", title, got, want)
		}
		if _, err := exec.LookPath("git"); err != nil || want == "" {
			continue
		}
		if out, err := exec.Command("git", "check-ref-format", "--branch", "fix/CLA-32-"+want).CombinedOutput(); err != nil {
			t.Errorf("fix/CLA-32-%s is not a valid branch: %v %s", want, err, out)
		}
	}
}
