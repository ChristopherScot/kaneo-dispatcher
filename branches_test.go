package main

import (
	"os/exec"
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
		t.Fatalf("author payload branch = %q, want %q", got, readableBranch)
	}
	lookedUp := false
	for _, call := range f.github.calls() {
		lookedUp = lookedUp || strings.Contains(call, "/pulls?") && strings.Contains(call, "head=TestOwner%3Afix%2FCLA-32-")
	}
	if !lookedUp {
		t.Errorf("PR lookup did not use the ticket branch: %v", f.github.calls())
	}
	// The title changes; the branch the author pushed to must not.
	f.readableTask("in-review")
	f.kaneo.tasks["t1"]["title"] = "Renamed after the author started"
	pr := openPR("abc")[0]
	pr["head"].(map[string]any)["ref"] = readableBranch
	f.github.prs["TestOwner:"+readableBranch] = []map[string]any{pr}
	delete(f.github.prs, "TestOwner:fix/t1")
	test := commandFor(t, f, "in-review")
	if p := reviewPayload(t, test.Prompt); p.Branch != readableBranch || p.PR != 1 {
		t.Fatalf("test command on %q with PR %d, want the recorded %s and its PR", p.Branch, p.PR, readableBranch)
	}
	// A fresh worker starts from the payload alone; the dispatcher checks it
	// against the same branch.
	if code := reportTo(t, f, test, "test-started"); code != 200 {
		t.Fatalf("test start on the recorded branch refused: %d; %s", code, f.log.String())
	}
}

// Two replicas snapshotting the first command at once must hand out one
// name: the loser of the write reads the winner's record.
func TestFirstBranchRecordWinsTheRace(t *testing.T) {
	f := newFixture(t)
	if _, err := f.d.recordBranch(t.Context(), "other", "fix/other"); err != nil { // the map exists, so records update it
		t.Fatal(err)
	}
	other := &dispatcher{stateMaps: f.d.stateMaps}
	f.d.stateMaps = &racingMaps{ConfigMapInterface: f.d.stateMaps, name: branchMap, other: func() {
		if _, err := other.recordBranch(t.Context(), "t1", "fix/CLA-32-theirs"); err != nil {
			t.Errorf("other replica's recordBranch error = %v", err)
		}
	}}
	if got, err := f.d.recordBranch(t.Context(), "t1", "fix/CLA-32-ours"); err != nil || got != "fix/CLA-32-theirs" {
		t.Errorf("recordBranch after a conflicting record = %q, %v; want the first record", got, err)
	}
}

// Work that began before branches were recorded lives on fix/<task-id>. The
// first command after the upgrade must resume it there, whatever GitHub still
// holds of it, and record that name so nothing later renames it.
func TestLegacyTaskBranchIsResumedNotRenamed(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prState string // "" for no PR
		ref     string // the legacy branch head; "" for a deleted branch
		mode    string
	}{
		{name: "open PR", prState: "open", ref: "abc", mode: "resume"},
		{name: "closed PR, branch kept", prState: "closed", ref: "abc", mode: "resume"},
		{name: "closed PR, branch deleted", prState: "closed", mode: "author"},
		{name: "pushed commits, no PR", ref: "abc", mode: "resume"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.readableTask("to-do")
			if tc.prState != "" {
				pr := openPR("abc")[0]
				pr["state"] = tc.prState
				f.github.prs["TestOwner:fix/t1"] = []map[string]any{pr}
			}
			f.github.refs = map[string]string{"fix/t1": tc.ref}
			command := commandFor(t, f, "to-do")
			if p := reviewPayload(t, command.Prompt); p.Branch != "fix/t1" || command.Prompt.Template != tc.mode {
				t.Fatalf("legacy work got %s on %q, want %s on fix/t1", command.Prompt.Template, p.Branch, tc.mode)
			}
			if branch, err := f.d.recordedBranch(t.Context(), "t1"); err != nil || branch != "fix/t1" {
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
	slugs := map[string]string{
		"Use readable branch names: durable refs!": "use-readable-branch-names-durable-refs",
		"  --Fix (the) Thing--  ":                  "fix-the-thing",
		"Ünïcödé only ✓":                           "n-c-d-only",
		"!!!":                                      "",
		"a-very-long-title-that-keeps-going-past-the-limit-of-forty": "a-very-long-title-that-keeps-going-past",
		"supercalifragilisticexpialidociousandthensomemoreletters":   "supercalifragilisticexpialidociousandthe",
	}
	for title, want := range slugs {
		if got := branchSlug(title); got != want {
			t.Errorf("branchSlug(%q) = %q, want %q", title, got, want)
		}
	}
	t.Run("git check-ref-format", func(t *testing.T) {
		if _, err := exec.LookPath("git"); err != nil {
			t.Skip("git not found")
		}
		for _, slug := range slugs {
			if slug == "" {
				continue
			}
			if out, err := exec.Command("git", "check-ref-format", "--branch", "fix/CLA-32-"+slug).CombinedOutput(); err != nil {
				t.Errorf("fix/CLA-32-%s is not a valid branch: %v %s", slug, err, out)
			}
		}
	})
}

// A ticket ID is not unique over time: a project key can be changed or
// reused, and a new project numbers its tasks from 1 again. When the
// readable name already holds someone else's branch or PR, a fresh task
// must not inherit it; it takes fix/<task-id>, which only it can own.
func TestReadableNameTakenByAnotherTaskFallsBackToTheTaskID(t *testing.T) {
	const taken = "fix/CLA-32-fix-tests"
	foreign := func(state, merged string) []map[string]any {
		pr := openPR("foreign-sha")[0]
		pr["number"], pr["state"], pr["head"].(map[string]any)["ref"] = 9, state, taken
		if merged != "" {
			pr["merged_at"] = merged
		}
		return []map[string]any{pr}
	}
	for _, tc := range []struct {
		name     string
		prs      []map[string]any
		ref      string
		recorded bool // recorded for another task that has pushed nothing yet
	}{
		{name: "merged PR", prs: foreign("closed", "2026-01-01T00:00:00Z")},
		{name: "open PR", prs: foreign("open", ""), ref: "foreign-sha"},
		{name: "branch, no PR", ref: "foreign-sha"},
		{name: "recorded, nothing pushed", recorded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.readableTask("to-do")
			f.kaneo.tasks["t1"]["title"] = "Fix tests"
			if tc.recorded {
				if _, err := f.d.recordBranch(t.Context(), "t0", taken); err != nil {
					t.Fatal(err)
				}
			}
			if tc.prs != nil {
				f.github.prs["TestOwner:"+taken] = tc.prs
			}
			f.github.refs = map[string]string{"fix/t1": "", taken: tc.ref}
			author := commandFor(t, f, "to-do")
			if p := reviewPayload(t, author.Prompt); p.Branch != "fix/t1" || p.PR != 0 || author.Prompt.Template != "author" {
				t.Fatalf("fresh task got %s on %q with PR %d, want author on fix/t1 and no PR", author.Prompt.Template, p.Branch, p.PR)
			}
			f.readableTask("in-progress")
			f.kaneo.tasks["t1"]["title"] = "Fix tests"
			if s := f.reconcile(false); len(s.completed) != 0 || f.kaneo.tasks["t1"]["status"] == "done" {
				t.Fatalf("sweep = %+v, status = %v; another task's PR completed a fresh card", s, f.kaneo.tasks["t1"]["status"])
			}
		})
	}
}
