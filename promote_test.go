package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// A rate_limit_event as Claude Code 2.1 printed it in claude-session-1.
const capturedUsage = `{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","resetsAt":1795849200,"rateLimitType":"five_hour","overageStatus":"rejected","overageDisabledReason":"no_limits_configured","isUsingOverage":false,"unifiedWindows":{"five_hour":{"utilization":0.6,"resetsAt":1795849200,"status":"allowed"},"seven_day":{"utilization":0.5,"resetsAt":1796036400,"status":"allowed"}}},"uuid":"u","session_id":"s"}`

// promotable sets up a fixture whose work account is nearly unused.
func promotable(t *testing.T) *fixture {
	f := newFixture(t)
	f.d.minRemaining = 0.5
	f.setUsage(0.1, 0.1)
	return f
}

func (f *fixture) setUsage(fiveHour, sevenDay float64) {
	f.d.usage = func(context.Context, string) (claudeUsage, error) {
		return claudeUsage{FiveHour: usageWindow{Utilization: fiveHour}, SevenDay: usageWindow{Utilization: sevenDay}}, nil
	}
}

func (f *fixture) promote(dry bool) promotion {
	f.t.Helper()
	p, err := f.d.promote(f.t.Context(), dry)
	if err != nil {
		f.t.Fatalf("promote: %v", err)
	}
	return p
}

func (f *fixture) status(id string) any { return f.kaneo.tasks[id]["status"] }

func TestPromoteMovesHighestPriorityThenOldest(t *testing.T) {
	f := promotable(t)
	base := time.Now().Add(-time.Hour)
	f.enqueue("low", backlogColumn, "low", base)
	f.enqueue("high-new", backlogColumn, "high", base.Add(time.Minute))
	f.enqueue("high-old", backlogColumn, "high", base)
	p := f.promote(false)
	if !strings.HasPrefix(p.promoted, "proj: high-old") || f.status("high-old") != authorColumn {
		t.Fatalf("promoted %q; high-old is %v", p.promoted, f.status("high-old"))
	}
	if f.status("high-new") != backlogColumn || f.status("low") != backlogColumn || f.kaneo.puts != 1 {
		t.Fatalf("more than one card moved: %d puts", f.kaneo.puts)
	}
}

func TestPromoteHoldsWhileAnyActiveColumnHasWork(t *testing.T) {
	for _, column := range []string{"to-do", "in-progress", "in-review", "mergeable"} {
		t.Run(column, func(t *testing.T) {
			f := promotable(t)
			f.enqueue("waiting", backlogColumn, "urgent", time.Now())
			f.enqueue("working", column, "low", time.Now())
			if p := f.promote(false); p.held == "" || f.status("waiting") != backlogColumn {
				t.Fatalf("promoted while %s had work: %+v", column, p)
			}
			f.wantUntouched()
		})
	}
}

func TestPromoteIgnoresParkedAndFinishedCards(t *testing.T) {
	f := promotable(t)
	f.enqueue("parked", "needs-human-review", "urgent", time.Now())
	f.enqueue("finished", "done", "urgent", time.Now())
	f.enqueue("next", backlogColumn, "low", time.Now())
	if f.promote(false); f.status("next") != authorColumn {
		t.Fatal("parked or finished cards blocked promotion")
	}
}

func TestPromoteRequiresHalfOfBothWindows(t *testing.T) {
	for _, tc := range []struct {
		fiveHour, sevenDay float64
		moves              bool
	}{
		{0.49, 0.49, true},
		{0.5, 0.1, false},
		{0.1, 0.5, false},
		{0.9, 0.9, false},
	} {
		f := promotable(t)
		f.setUsage(tc.fiveHour, tc.sevenDay)
		f.enqueue("c", backlogColumn, "medium", time.Now())
		f.promote(false)
		if moved := f.status("c") == authorColumn; moved != tc.moves {
			t.Errorf("usage %.2f/%.2f: moved=%v, want %v", tc.fiveHour, tc.sevenDay, moved, tc.moves)
		}
	}
}

func TestPromoteFailsClosedWhenUsageIsUnreadable(t *testing.T) {
	f := promotable(t)
	f.d.usage = func(context.Context, string) (claudeUsage, error) { return claudeUsage{}, errors.New("probe exited 1") }
	f.enqueue("c", backlogColumn, "medium", time.Now())
	if _, err := f.d.promote(t.Context(), false); err == nil || f.status("c") != backlogColumn {
		t.Fatalf("promoted without a usage reading: %v", err)
	}
}

func TestPromoteHoldsWhileAPodIsRunningAStage(t *testing.T) {
	f := promotable(t)
	f.pods.busy = true
	f.enqueue("c", backlogColumn, "medium", time.Now())
	if p := f.promote(false); p.held == "" || f.status("c") != backlogColumn {
		t.Fatalf("promoted beside a running worker: %+v", p)
	}
}

func TestPromoteHoldsWhileACommandIsUnacknowledged(t *testing.T) {
	f := promotable(t)
	cm, err := f.d.commandStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	issued := &workerCommand{ID: "cmd", Repo: "TestOwner/testrepo", Stage: "test", Phase: "issued", Column: "in-review", IssuedAt: time.Now()}
	if err := f.d.saveCommandRecord(t.Context(), cm, "elsewhere", issued); err != nil {
		t.Fatal(err)
	}
	f.enqueue("c", backlogColumn, "medium", time.Now())
	if p := f.promote(false); p.held == "" || f.status("c") != backlogColumn {
		t.Fatalf("promoted with an open command: %+v", p)
	}
	f.wantUntouched()
}

func TestPromoteSkipsCardsThatAreNotFreshStandaloneWork(t *testing.T) {
	f := promotable(t)
	f.enqueue("manual", backlogColumn, "urgent", time.Now())
	f.kaneo.labels["manual"] = append(f.kaneo.labels["manual"], manualLabel)
	f.enqueue("unlabelled", backlogColumn, "urgent", time.Now())
	f.kaneo.labels["unlabelled"] = nil
	f.enqueue("foreign", backlogColumn, "urgent", time.Now())
	f.kaneo.labels["foreign"] = []string{"repo:SomeoneElse/repo"}
	f.enqueue("failed", backlogColumn, "urgent", time.Now())
	f.enqueue("moved", backlogColumn, "urgent", time.Now())
	cm, err := f.d.commandStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	failed := &workerCommand{ID: "old", Repo: "TestOwner/testrepo", Stage: "author", Phase: "finished", Column: authorColumn, Outcome: "author-failed"}
	if err := f.d.saveCommandRecord(t.Context(), cm, "failed", failed); err != nil {
		t.Fatal(err)
	}
	if err := f.d.saveCommandRecord(t.Context(), cm, "move.moved", &workflowMove{Task: "moved", From: authorColumn, To: backlogColumn}); err != nil {
		t.Fatal(err)
	}
	f.enqueue("parent", backlogColumn, "urgent", time.Now())
	f.enqueue("child", backlogColumn, "urgent", time.Now())
	f.kaneo.relations = []taskRelation{{Type: "subtask", Source: "parent", Target: "child"}}

	if p := f.promote(false); p.held != "no eligible backlog card" {
		t.Fatalf("promoted an ineligible card: %+v", p)
	}
	f.wantUntouched()
	f.enqueue("fresh", backlogColumn, "low", time.Now())
	if f.promote(false); f.status("fresh") != authorColumn {
		t.Fatal("a fresh card behind ineligible ones was not promoted")
	}
}

func TestPromoteDryRunMovesNothing(t *testing.T) {
	f := promotable(t)
	f.enqueue("c", backlogColumn, "medium", time.Now())
	if p := f.promote(true); p.promoted == "" || f.kaneo.puts != 0 || f.status("c") != backlogColumn {
		t.Fatalf("dry run: %+v, %d puts", p, f.kaneo.puts)
	}
}

func TestPromoteRouteRequiresSignature(t *testing.T) {
	f := promotable(t)
	f.enqueue("c", backlogColumn, "medium", time.Now())
	if w := f.post("/promote", ""); w.Code != 401 || f.status("c") != backlogColumn {
		t.Fatalf("unsigned promote answered %d", w.Code)
	}
	if w := f.signed("/promote", ""); w.Code != 202 || f.status("c") != authorColumn {
		t.Fatalf("signed promote answered %d; card is %v", w.Code, f.status("c"))
	}
}

func TestParseUsageReadsClaudeCodeEvent(t *testing.T) {
	u, err := parseUsage([]byte(capturedUsage + "\n"))
	if err != nil || u.FiveHour.Utilization != 0.6 || u.SevenDay.Utilization != 0.5 {
		t.Fatalf("%+v %v", u, err)
	}
	if u.allows(0.5) {
		t.Fatal("60% used leaves less than half")
	}
}

func TestParseUsageRejectsIncompleteReports(t *testing.T) {
	for _, line := range []string{
		``,
		`{"type":"result"}`,
		`{"type":"rate_limit_event","rate_limit_info":{"unifiedWindows":{"five_hour":{"utilization":0.1}}}}`,
		`{"type":"rate_limit_event","rate_limit_info":{"unifiedWindows":{"five_hour":{"utilization":-1},"seven_day":{"utilization":0.1}}}}`,
	} {
		if _, err := parseUsage([]byte(line)); err == nil {
			t.Errorf("accepted %q", line)
		}
	}
}

func TestBacklogPromotionIsTheOnlyAutomatedExitFromBacklogBesidesWorkflows(t *testing.T) {
	if got, err := fsmEvent(t.Context(), newTicketFSM(backlogColumn), "backlog-promoted"); err != nil || got != authorColumn {
		t.Fatalf("backlog-promoted: %v %v", got, err)
	}
	if _, err := fsmEvent(t.Context(), newTicketFSM("in-review"), "backlog-promoted"); err == nil {
		t.Fatal("backlog-promoted accepted outside backlog")
	}
}

func TestPromoteHoldsWhenAnotherBoardIsBusy(t *testing.T) {
	f := promotable(t)
	f.addProject("second")
	f.enqueue("waiting", backlogColumn, "urgent", time.Now())
	f.enqueueProject("second", "working", "in-review", "low", time.Now())
	if p := f.promote(false); !strings.HasPrefix(p.held, "second: pipeline busy") || f.status("waiting") != backlogColumn {
		t.Fatalf("promoted while another board shares the pods: %+v", p)
	}
	f.wantUntouched()
}

func TestPromotePicksTheBestCardAcrossBoards(t *testing.T) {
	f := promotable(t)
	f.addProject("second")
	base := time.Now().Add(-time.Hour)
	f.enqueue("first-board-high", backlogColumn, "high", base)
	f.enqueueProject("second", "second-board-urgent", backlogColumn, "urgent", base.Add(time.Minute))
	f.enqueueProject("unlisted", "unlisted-urgent", backlogColumn, "urgent", base.Add(-time.Hour))
	p := f.promote(false)
	if !strings.HasPrefix(p.promoted, "second: second-board-urgent") || f.status("second-board-urgent") != authorColumn {
		t.Fatalf("promoted %q", p.promoted)
	}
	if f.status("first-board-high") != backlogColumn || f.status("unlisted-urgent") != backlogColumn || f.kaneo.puts != 1 {
		t.Fatal("more than one card, or an unlisted board's card, moved")
	}
}
