package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

// boardWith is a board holding one card in one column, plus a very old
// card in an inert column that must never be looked at.
func boardWith(column, id, ticket, createdAt string) map[string]any {
	columns := []map[string]any{}
	for _, slug := range ticketColumns {
		tasks := []map[string]any{}
		if slug == column {
			tasks = append(tasks, map[string]any{"id": id, "ticketId": ticket, "createdAt": createdAt})
		}
		if slug == "backlog" {
			tasks = append(tasks, map[string]any{"id": "waiting", "ticketId": "T-9", "createdAt": ago(99 * time.Hour)})
		}
		columns = append(columns, map[string]any{"slug": slug, "tasks": tasks})
	}
	return map[string]any{"data": map[string]any{"columns": columns}}
}

// moved records that a card changed column `when` ago, among other
// activity that is not a move.
func (f *fixture) moved(id string, when time.Duration) {
	f.kaneo.activity[id] = []map[string]string{
		{"type": "comment", "createdAt": ago(1 * time.Minute)},
		{"type": "status_changed", "createdAt": ago(when)},
	}
}

// stale puts one card in a column, moved there long enough ago to be
// owed work, with a single repo label.
func (f *fixture) stale(column string) {
	f.kaneo.tasks["t1"] = map[string]any{"id": "t1", "projectId": "proj", "status": column}
	f.kaneo.board = boardWith(column, "t1", "T-1", ago(10*time.Hour))
	f.moved("t1", 5*time.Hour)
	f.kaneo.labels["t1"] = []string{"repo:testrepo"}
	if column == "in-review" || column == "mergeable" {
		f.github.prs["TestOwner:fix/t1"] = openPR("abc")
	}
}

func (f *fixture) reconcile(dry bool) sweep {
	f.t.Helper()
	s, err := f.d.reconcile(f.t.Context(), dry)
	if err != nil {
		f.t.Fatalf("reconcile: %v", err)
	}
	return s
}

func openPR(sha string) []map[string]any {
	return []map[string]any{{"merged_at": nil, "state": "open", "number": 1, "head": map[string]any{"sha": sha, "ref": "fix/t1", "repo": map[string]string{"full_name": "TestOwner/testrepo"}}}}
}

func TestReconcileUsesWorkerStartForRetryDelay(t *testing.T) {
	for _, tc := range []struct {
		name, column, startedStage string
		movedAgo, startedAgo       time.Duration
		wantLaunch                 bool
	}{
		{"new queued card", "to-do", "", time.Minute, 0, true},
		{"unclaimed retry", "to-do", "", 16 * time.Minute, 0, true},
		{"worker started", "in-review", "stage-test", 6 * time.Hour, time.Hour, false},
		{"started attempt expired", "in-review", "stage-test", 6 * time.Hour, 5 * time.Hour, true},
		{"old attempt cannot delay new move", "to-do", "stage-author", 16 * time.Minute, time.Hour, true},
		{"other stage cannot claim work", "in-review", "stage-author", 16 * time.Minute, time.Minute, true},
		{"author started after moving", "in-progress", "stage-author", time.Hour, 59 * time.Minute, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.stale(tc.column)
			f.moved("t1", tc.movedAgo)
			if tc.startedStage != "" {
				f.kaneo.activity["t1"] = append(f.kaneo.activity["t1"], map[string]string{
					"type": "comment", "content": "Work started: " + tc.startedStage, "createdAt": ago(tc.startedAgo),
				})
			}
			s := f.reconcile(false)
			if len(s.errors) != 0 {
				t.Fatalf("sweep errors: %v", s.errors)
			}
			if got := len(f.pods.launches()) > 0; got != tc.wantLaunch {
				t.Fatalf("launched=%v, want %v; sweep=%+v", got, tc.wantLaunch, s)
			}
		})
	}
}

func TestInertColumnsAreNotSwept(t *testing.T) {
	f := newFixture(t)
	f.kaneo.board = boardWith("to-do", "t1", "T-1", ago(10*time.Hour))
	f.moved("t1", time.Minute)
	f.kaneo.labels["t1"] = []string{"repo:testrepo"}
	// boardWith also plants a 99h-old card in needs-human-review.
	if s := f.reconcile(false); s.checked != 1 {
		t.Errorf("checked %d cards, want 1: backlog is inert", s.checked)
	}
}

// The author moves a card to In Progress first and works second, so an
// author that dies in between strands it where nothing dispatches from.
// A stale card there goes back to the author, which owns resume policy.
func TestStrandedInProgressCardIsHandedBackToTheAuthor(t *testing.T) {
	f := newFixture(t)
	f.stale("in-progress")
	// The existing PR is for the author to resume.
	f.github.prs["TestOwner:fix/t1"] = openPR("abc")
	s := f.reconcile(false)
	if len(s.redispatched) != 1 || s.redispatched[0] != "proj: T-1 (in-progress, 5h)" {
		t.Errorf("sweep = %+v, want T-1 handed back after 5h in in-progress", s)
	}
	l := f.pods.launches()
	want := []string{"sh", "-c", launchLine, "/usr/local/bin/stage-author", "t1", "TestOwner/testrepo"}
	if len(l) != 1 || l[0].pod != "claude-session-0" || (len(l[0].argv) != len(want)+1 || !slices.Equal(l[0].argv[:len(want)], want) || l[0].argv[len(want)] == "") {
		t.Errorf("launches = %v, want the author stage in claude-session-0 with t1 and its repo", l)
	}
}

func TestStaleToDoWithExistingPRResumesAuthor(t *testing.T) {
	f := newFixture(t)
	f.stale("to-do")
	f.github.prs["TestOwner:fix/t1"] = openPR("abc")
	s := f.reconcile(false)
	if len(s.redispatched) != 1 || len(s.skipped) != 0 {
		t.Fatalf("rework was stranded: %+v", s)
	}
	if launches := f.pods.launches(); len(launches) != 1 || launches[0].pod != "claude-session-0" {
		t.Fatalf("launches=%v", launches)
	}
}

func TestStaleCardWithNoWorkIsRedispatched(t *testing.T) {
	f := newFixture(t)
	f.stale("to-do")
	s := f.reconcile(false)
	if len(s.redispatched) != 1 || s.redispatched[0] != "proj: T-1 (to-do, 5h)" {
		t.Errorf("redispatched = %v, want T-1 after 5h in to-do", s.redispatched)
	}
	l := f.pods.launches()
	if len(l) != 1 || l[0].pod != "claude-session-0" || l[0].argv[4] != "t1" {
		t.Errorf("launches = %v, want the author stage with the raw id t1", l)
	}
	f.wantLog("stuck card, re-dispatching")
}

func TestDryRunReportsWithoutLaunching(t *testing.T) {
	f := newFixture(t)
	f.stale("to-do")
	s := f.reconcile(true)
	if len(s.redispatched) != 1 || s.redispatched[0] != "proj: T-1 (to-do, 5h) [dry-run]" {
		t.Errorf("redispatched = %v, want a dry-run line", s.redispatched)
	}
	if calls := f.pods.all(); len(calls) != 0 {
		t.Errorf("a dry run touched a pod: %v", calls)
	}
	// Nor woke the set: a dry run on a sleeping board must leave it
	// asleep, or the hourly sweep's dry run would be a wake-up call.
	f.wantUntouched()
}

// Created straight into the column, never moved: creation is the clock.
func TestCardWithNoMovesUsesItsCreationTime(t *testing.T) {
	f := newFixture(t)
	f.kaneo.board = boardWith("to-do", "t1", "T-1", ago(6*time.Hour))
	f.kaneo.labels["t1"] = []string{"repo:testrepo"}
	if s := f.reconcile(true); len(s.redispatched) != 1 {
		t.Errorf("sweep = %+v, want the 6h-old card found", s)
	}
}

// A card the sweep cannot date must be reported, not pass as fresh
// forever.
func TestCardWithoutAClockIsAnError(t *testing.T) {
	for _, tc := range []struct {
		name, createdAt string
	}{
		{name: "NoCreatedAt"},
		{name: "UnparseableCreatedAt", createdAt: "yesterday-ish"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.kaneo.board = boardWith("to-do", "t1", "T-1", tc.createdAt)
			f.kaneo.labels["t1"] = []string{"repo:testrepo"}
			s := f.reconcile(true)
			if len(s.errors) != 1 || len(s.redispatched)+len(s.skipped) != 0 {
				t.Errorf("sweep = %+v, want exactly one error", s)
			}
		})
	}
}

func TestUnparseableMoveTimeIsAnError(t *testing.T) {
	f := newFixture(t)
	f.kaneo.board = boardWith("to-do", "t1", "T-1", ago(10*time.Hour))
	f.kaneo.labels["t1"] = []string{"repo:testrepo"}
	f.kaneo.activity["t1"] = []map[string]string{{"type": "status_changed", "createdAt": "not a time"}}
	if s := f.reconcile(true); len(s.errors) != 1 || len(s.redispatched) != 0 {
		t.Errorf("sweep = %+v, want one error and no redispatch", s)
	}
}

func TestStaleInReviewResumesWithExistingPR(t *testing.T) {
	f := newFixture(t)
	f.stale("in-review")
	f.github.prs["TestOwner:fix/t1"] = openPR("abc")
	s := f.reconcile(false)
	if len(s.redispatched) != 1 || len(s.errors) != 0 {
		t.Fatalf("sweep = %+v, want review stage resumed", s)
	}
	if l := f.pods.launches(); len(l) != 1 || l[0].pod != "claude-session-2" {
		t.Errorf("launches = %v, want test pod", l)
	}
}

// CLA-13 was merged by hand while in In Review and carries no
// nightly/integration status; the test stage must not run against work
// that is already on main.
func TestMergedPullRequestEndsTheStoryInAnyColumn(t *testing.T) {
	for _, column := range []string{"to-do", "in-progress", "in-review", "mergeable", "needs-human-review"} {
		t.Run(column, func(t *testing.T) {
			f := newFixture(t)
			f.stale(column)
			f.github.prs["TestOwner:fix/t1"] = []map[string]any{{"merged_at": "2026-11-01T00:00:00Z", "number": 1, "base": map[string]any{"ref": "main", "repo": map[string]string{"full_name": "TestOwner/testrepo"}}, "head": map[string]any{"sha": "abc", "ref": "fix/t1", "repo": map[string]string{"full_name": "TestOwner/testrepo"}}}}
			f.kaneo.tasks["t1"] = map[string]any{"id": "t1", "projectId": "proj", "status": column, "title": "keep me", "dueDate": nil}
			s := f.reconcile(false)
			if len(s.completed) != 1 || len(s.redispatched) != 0 {
				t.Errorf("sweep = %+v, want the merged card completed", s)
			}
			f.wantNoLaunch()
		})
	}
}

func TestMergeableWithAnUnmergedPullRequestIsRedispatched(t *testing.T) {
	f := newFixture(t)
	f.stale("mergeable")
	f.github.prs["TestOwner:fix/t1"] = openPR("abc")
	if s := f.reconcile(false); len(s.redispatched) != 1 {
		t.Errorf("sweep = %+v, want the merge stage re-run", s)
	}
	if l := f.pods.launches(); len(l) != 1 || l[0].pod != "claude-session-1" {
		t.Errorf("launches = %v, want the merge pod", l)
	}
}

// The Node sweep put a failed wake in errors, because it threw inside
// the per-card try. "redispatched" over a card that never started is
// worse than silence: the summary line is what a morning reads.
func TestFailedWakeDuringASweepIsAnErrorNotARedispatch(t *testing.T) {
	f := newFixture(t)
	f.stale("to-do")
	f.pods.wakeErr = errors.New("cannot scale claude-session to 3: forbidden")
	s := f.reconcile(false)
	if len(s.errors) != 1 || !strings.Contains(s.errors[0], "proj: T-1: wake: cannot scale") {
		t.Errorf("errors = %v, want the wake failure under T-1", s.errors)
	}
	if len(s.redispatched) != 0 {
		t.Errorf("redispatched = %v, want nothing: no stage was started", s.redispatched)
	}
	f.wantNoLaunch()
}

// An error must not read as "nothing to do".
func TestGitHubFailureIsReportedNotTreatedAsNoWork(t *testing.T) {
	f := newFixture(t)
	f.stale("to-do")
	f.github.fail = http.StatusUnauthorized
	s := f.reconcile(false)
	if len(s.errors) != 1 || !strings.HasPrefix(s.errors[0], "proj: T-1: ") || len(s.redispatched) != 0 {
		t.Errorf("sweep = %+v, want one error and no redispatch", s)
	}
	f.wantNoLaunch()
}

// Outside-owner labels are skipped before GitHub access.
func TestOutsideOwnerIsSkippedWithoutGitHubAccess(t *testing.T) {
	f := newFixture(t)
	f.stale("to-do")
	f.kaneo.labels["t1"] = []string{"repo:Other/gamma"}
	f.reconcile(true)
	hits := f.github.calls()
	if len(hits) != 0 {
		t.Errorf("outside owner triggered GitHub calls: %v", hits)
	}
}

func TestSkipReasonsReadTheSameAsTheWebhookLogs(t *testing.T) {
	f := newFixture(t)
	f.stale("to-do")
	f.kaneo.labels["t1"] = []string{"repo:Other/elsewhere"}
	s := f.reconcile(true)
	want := `proj: T-1: workflow blocked: repository "Other/elsewhere" is outside allowed owner TestOwner/*`
	if len(s.skipped) != 1 || s.skipped[0] != want {
		t.Errorf("skipped = %v, want [%q]", s.skipped, want)
	}
}

func TestUnreadableBoardIsAnError(t *testing.T) {
	f := newFixture(t)
	f.kaneo.board = map[string]any{"error": "nope"}
	if result, err := f.d.reconcile(t.Context(), false); err == nil && len(result.errors) == 0 {
		t.Error("a board that is not a board was swept without error")
	}
}

func TestReconcileEndpoint(t *testing.T) {
	f := newFixture(t)
	f.stale("to-do")

	w := f.serve(httptest.NewRequest(http.MethodGet, "/reconcile", nil))
	if w.Code != http.StatusMethodNotAllowed || !strings.Contains(w.Body.String(), "POST with a signature") {
		t.Errorf("GET /reconcile = %d %q, want 405 saying how", w.Code, w.Body.String())
	}
	if w := f.post("/reconcile", ""); w.Code != http.StatusUnauthorized {
		t.Errorf("unsigned POST /reconcile = %d, want 401", w.Code)
	}
	if w := f.signed("/reconcile?dry", ""); w.Code != http.StatusAccepted {
		t.Errorf("signed dry POST = %d, want 202", w.Code)
	}
	f.wantLog(`card="proj: T-1 (to-do, 5h) [dry-run]"`)
	f.wantNoLaunch()

	// Only the flag is a dry run, not any URL that happens to spell it.
	if w := f.signed("/reconcile?foundry=1", ""); w.Code != http.StatusAccepted {
		t.Errorf("signed POST = %d, want 202", w.Code)
	}
	f.wantLog(`card="proj: T-1 (to-do, 5h)"`)
	if len(f.pods.launches()) != 1 {
		t.Error("a real sweep did not launch the stuck card's stage")
	}
}

func TestBusySweepIsNotCountedAsDispatched(t *testing.T) {
	f := newFixture(t)
	f.stale("to-do")
	f.pods.busy = true
	s := f.reconcile(false)
	if len(s.redispatched) != 0 || len(s.skipped) != 1 {
		t.Fatalf("%+v", s)
	}
	f.wantNoLaunch()
}

func TestMergedCompletionGuards(t *testing.T) {
	for _, mode := range []string{"fresh", "dry", "moved", "made-manual", "other-project", "missing-done", "put-fails", "newer-open", "fork"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			f.stale("in-progress")
			pr := openPR("abc")[0]
			pr["merged_at"] = "2026-11-01T00:00:00Z"
			pr["base"] = map[string]any{"ref": "main", "repo": map[string]string{"full_name": "TestOwner/testrepo"}}
			f.github.prs["TestOwner:fix/t1"] = []map[string]any{pr}
			f.kaneo.tasks["t1"] = map[string]any{"id": "t1", "projectId": "proj", "status": "in-progress", "title": "preserve", "dueDate": nil}
			switch mode {
			case "fresh":
				f.moved("t1", time.Minute)
			case "moved":
				f.kaneo.tasks["t1"]["status"] = "backlog"
			case "made-manual":
				f.beforeGET("/api/activity/t1", func() { f.kaneo.labels["t1"] = append(f.kaneo.labels["t1"], manualLabel) })
			case "other-project":
				f.kaneo.tasks["t1"]["projectId"] = "elsewhere"
			case "missing-done":
				f.kaneo.board.(map[string]any)["data"].(map[string]any)["columns"].([]map[string]any)[1]["slug"] = "missing"
			case "put-fails":
				f.kaneo.putStatus = 500
			case "newer-open":
				newer := openPR("new")[0]
				newer["number"] = 2
				f.github.prs["TestOwner:fix/t1"] = append(f.github.prs["TestOwner:fix/t1"], newer)
			case "fork":
				pr["head"].(map[string]any)["repo"] = map[string]string{"full_name": "Other/testrepo"}
			}
			s := f.reconcile(mode == "dry")
			if mode == "fresh" || mode == "dry" {
				if len(s.completed) != 1 {
					t.Fatalf("%+v", s)
				}
				f.wantUntouched()
			} else if len(s.completed) != 0 {
				t.Fatalf("unexpected completion: %+v", s)
			}
			wantPuts := 0
			if mode == "fresh" || mode == "put-fails" {
				wantPuts = 1
			}
			if f.kaneo.puts != wantPuts {
				t.Fatalf("puts=%d want %d", f.kaneo.puts, wantPuts)
			}
			if mode == "fresh" {
				task := f.kaneo.tasks["t1"]
				if task["title"] != "preserve" || task["status"] != "done" {
					t.Fatal(task)
				}
				if _, ok := task["dueDate"]; ok {
					t.Fatal("null sent in PUT")
				}
			}
			if mode == "missing-done" || mode == "put-fails" {
				if len(s.errors) != 1 {
					t.Fatalf("%+v", s)
				}
				f.wantUntouched()
			}
		})
	}
}
