package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"
)

// A rate_limit_event as Claude Code 2.1 printed it in claude-session-1.
const capturedUsage = `{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","resetsAt":1795849200,"rateLimitType":"five_hour","overageStatus":"rejected","overageDisabledReason":"no_limits_configured","isUsingOverage":false,"unifiedWindows":{"five_hour":{"utilization":0.6,"resetsAt":1795849200,"status":"allowed"},"seven_day":{"utilization":0.5,"resetsAt":1796036400,"status":"allowed"}}},"uuid":"u","session_id":"s"}`

// promotable is a fixture whose work account is nearly unused.
func promotable(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t)
	f.d.minRemaining = 0.5
	f.setUsage(0.1, 0.1)
	return f
}

func (f *fixture) setUsage(fiveHour, sevenDay float64) {
	f.d.usage = func(context.Context) (claudeUsage, error) {
		return claudeUsage{FiveHour: fiveHour, SevenDay: sevenDay}, nil
	}
}

// promote runs a pass that must end in a promotion or a hold; any other
// error fails the test.
func (f *fixture) promote(dry bool) promotion {
	f.t.Helper()
	p, err := f.d.promote(f.t.Context(), dry)
	if err != nil && !errors.Is(err, errHeld) {
		f.t.Fatalf("promote(dry=%v) error = %v, want a promotion or a hold", dry, err)
	}
	return p
}

func (f *fixture) status(id string) any { return f.kaneo.tasks[id]["status"] }

// wantColumns checks where each named card is.
func (f *fixture) wantColumns(want map[string]string) {
	f.t.Helper()
	for id, column := range want {
		if got := f.status(id); got != column {
			f.t.Errorf("card %s is in %v, want %s", id, got, column)
		}
	}
}

func (f *fixture) saveRecord(key string, value any) {
	f.t.Helper()
	cm, err := f.d.commandStore(f.t.Context())
	if err != nil {
		f.t.Fatal(err)
	}
	if err := f.d.saveCommandRecord(f.t.Context(), cm, key, value); err != nil {
		f.t.Fatalf("saveCommandRecord(%s) error = %v", key, err)
	}
}

func TestPromoteMovesHighestPriorityThenOldest(t *testing.T) {
	f := promotable(t)
	base := time.Now().Add(-time.Hour)
	f.enqueue("low", backlogColumn, "low", base)
	f.enqueue("high-new", backlogColumn, "high", base.Add(time.Minute))
	f.enqueue("high-old", backlogColumn, "high", base)
	f.promote(false)
	f.wantColumns(map[string]string{"high-old": authorColumn, "high-new": backlogColumn, "low": backlogColumn})
	if f.kaneo.puts != 1 {
		t.Errorf("promote made %d moves, want 1", f.kaneo.puts)
	}
}

func TestPromoteHoldsWhileAnyActiveColumnHasWork(t *testing.T) {
	for _, column := range []string{"to-do", "in-progress", "in-review", "mergeable"} {
		t.Run(column, func(t *testing.T) {
			f := promotable(t)
			f.enqueue("waiting", backlogColumn, "urgent", time.Now())
			f.enqueue("working", column, "low", time.Now())
			f.promote(false)
			f.wantColumns(map[string]string{"waiting": backlogColumn})
			f.wantUntouched()
		})
	}
}

func TestPromoteWithWorkflowParentsInProgress(t *testing.T) {
	for _, tc := range []struct {
		childColumn string
		wantNext    string
	}{
		{childColumn: "needs-human-review", wantNext: authorColumn},
		{childColumn: authorColumn, wantNext: backlogColumn},
		{childColumn: strandedColumn, wantNext: backlogColumn},
	} {
		t.Run(tc.childColumn, func(t *testing.T) {
			f := promotable(t)
			now := time.Now()
			f.enqueue("outer", strandedColumn, "low", now)
			f.enqueue("parent", strandedColumn, "low", now)
			f.enqueue("child", tc.childColumn, "low", now)
			f.enqueue("next", backlogColumn, "low", now)
			f.kaneo.relations = []taskRelation{
				{Type: "subtask", Source: "outer", Target: "parent"},
				{Type: "subtask", Source: "parent", Target: "child"},
			}

			f.promote(false)
			f.wantColumns(map[string]string{
				"outer": strandedColumn, "parent": strandedColumn,
				"child": tc.childColumn, "next": tc.wantNext,
			})
		})
	}
}

func TestPromoteIgnoresParkedAndFinishedCards(t *testing.T) {
	f := promotable(t)
	f.enqueue("parked", "needs-human-review", "urgent", time.Now())
	f.enqueue("finished", "done", "urgent", time.Now())
	f.enqueue("next", backlogColumn, "low", time.Now())
	f.promote(false)
	f.wantColumns(map[string]string{"next": authorColumn})
}

func TestPromoteRequiresMoreThanTheThresholdLeftInBothWindows(t *testing.T) {
	for _, tc := range []struct {
		name               string
		minRemaining       float64
		fiveHour, sevenDay float64
		moves              bool
	}{
		{name: "both_under_half", minRemaining: 0.5, fiveHour: 0.49, sevenDay: 0.49, moves: true},
		{name: "five_hour_at_half", minRemaining: 0.5, fiveHour: 0.5, sevenDay: 0.1},
		{name: "seven_day_at_half", minRemaining: 0.5, fiveHour: 0.1, sevenDay: 0.5},
		{name: "both_mostly_used", minRemaining: 0.5, fiveHour: 0.9, sevenDay: 0.9},
		{name: "at_30pct_threshold", minRemaining: 0.3, fiveHour: 0.7, sevenDay: 0.1},
		{name: "under_30pct_threshold", minRemaining: 0.3, fiveHour: 0.6999, sevenDay: 0.1, moves: true},
		{name: "at_20pct_threshold", minRemaining: 0.2, fiveHour: 0.1, sevenDay: 0.8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := promotable(t)
			f.d.minRemaining = tc.minRemaining
			f.setUsage(tc.fiveHour, tc.sevenDay)
			f.enqueue("c", backlogColumn, "medium", time.Now())
			f.promote(false)
			if moved := f.status("c") == authorColumn; moved != tc.moves {
				t.Errorf("used %.4f/%.4f with %.0f%% required: moved = %v, want %v", tc.fiveHour, tc.sevenDay, tc.minRemaining*100, moved, tc.moves)
			}
		})
	}
}

func TestPromoteFailsClosedWhenUsageIsUnreadable(t *testing.T) {
	f := promotable(t)
	f.d.usage = func(context.Context) (claudeUsage, error) { return claudeUsage{}, errors.New("probe exited 1") }
	f.enqueue("c", backlogColumn, "medium", time.Now())
	if _, err := f.d.promote(t.Context(), false); err == nil {
		t.Error("promote() error = nil without a usage reading, want error")
	}
	f.wantColumns(map[string]string{"c": backlogColumn})
}

func TestJobPromotionDoesNotTouchSessions(t *testing.T) {
	f := promotable(t)
	f.d.defaultBackend = jobBackend
	f.enqueue("c", backlogColumn, "medium", time.Now())
	f.d.usage = func(ctx context.Context) (claudeUsage, error) {
		return readUsage(ctx, f.d.workerImage, f.d.jobs, f.cluster.CoreV1().Pods(testNamespace))
	}

	// A previous probe reported low usage. Only this probe's result counts.
	for _, uid := range []string{"previous", "current"} {
		report := capturedUsage
		if uid == "previous" {
			report = strings.NewReplacer("0.6", "0.1", "0.5", "0.1").Replace(report)
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: uid, Namespace: testNamespace,
				Labels:          map[string]string{batchv1.ControllerUidLabel: uid},
				OwnerReferences: []metav1.OwnerReference{{UID: types.UID(uid), Controller: new(true)}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "usage", State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{Message: report},
				}}},
			},
		}
		if err := f.cluster.Tracker().Add(pod); err != nil {
			t.Fatal(err)
		}
	}
	f.cluster.PrependReactor("create", "jobs", func(a k8stesting.Action) (bool, runtime.Object, error) {
		j := a.(k8stesting.CreateAction).GetObject().(*batchv1.Job)
		if got := j.Spec.Template.Spec.Containers[0].Image; got != testImage {
			t.Errorf("usage image = %q, want %q", got, testImage)
		}
		if ttl := j.Spec.TTLSecondsAfterFinished; ttl == nil || *ttl <= 0 {
			t.Error("usage Job needs a positive cleanup TTL")
		}
		j.UID = "current"
		return true, j, nil
	})
	result := f.promote(false)
	if result.usage == nil || result.usage.FiveHour != 0.6 {
		t.Fatalf("expected the current usage report, got %+v", result.usage)
	}
	f.wantColumns(map[string]string{"c": backlogColumn})
	if got := f.pods.actions(); len(got) != 0 {
		t.Errorf("promotion touched session pods: %v", got)
	}
}

func TestPromoteHoldsWhileAPodIsRunningAStage(t *testing.T) {
	f := promotable(t)
	f.pods.busy = true
	f.enqueue("c", backlogColumn, "medium", time.Now())
	f.promote(false)
	f.wantColumns(map[string]string{"c": backlogColumn})
}

func TestPromoteHoldsWhileACommandIsUnacknowledged(t *testing.T) {
	f := promotable(t)
	f.saveRecord("elsewhere", &workerCommand{ID: "cmd", Repo: "TestOwner/testrepo", Stage: "test", Phase: "issued", Column: "in-review", IssuedAt: time.Now()})
	f.enqueue("c", backlogColumn, "medium", time.Now())
	f.promote(false)
	f.wantColumns(map[string]string{"c": backlogColumn})
	f.wantUntouched()
}

func TestPromoteReportsACorruptCommandStoreAsAnError(t *testing.T) {
	f := promotable(t)
	f.saveRecord("corrupt", map[string]string{"not": "a command"})
	f.enqueue("c", backlogColumn, "medium", time.Now())
	if _, err := f.d.promote(t.Context(), false); err == nil {
		t.Error("promote() error = nil with a corrupt command record, want error")
	}
	f.wantColumns(map[string]string{"c": backlogColumn})
}

func TestPromoteRechecksIdlenessAfterTheSlowSteps(t *testing.T) {
	f := promotable(t)
	f.enqueue("c", backlogColumn, "medium", time.Now())
	f.d.usage = func(context.Context) (claudeUsage, error) {
		// A human drags a card in while the probe runs.
		f.kaneo.mu.Lock()
		defer f.kaneo.mu.Unlock()
		f.kaneo.tasks["dragged"] = map[string]any{"id": "dragged", "projectId": "proj", "status": authorColumn, "createdAt": ago(time.Minute)}
		return claudeUsage{FiveHour: 0.1, SevenDay: 0.1}, nil
	}
	f.promote(false)
	f.wantColumns(map[string]string{"c": backlogColumn})
}

func TestPromoteMovesAtMostOneCardPerDay(t *testing.T) {
	f := promotable(t)
	f.enqueue("first", backlogColumn, "high", time.Now().Add(-time.Hour))
	f.enqueue("second", backlogColumn, "low", time.Now())
	f.promote(false)
	// The first card finishes quickly, leaving the board idle again.
	f.kaneo.tasks["first"]["status"] = "done"
	f.promote(false)
	f.wantColumns(map[string]string{"first": "done", "second": backlogColumn})
}

func TestPromoteClaimsEachDayOnceAcrossReplicas(t *testing.T) {
	f := promotable(t)
	today := f.d.today()
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- f.d.claimPromotion(t.Context(), today, "c") }()
	}
	var won, lost int
	for range 2 {
		switch err := <-results; {
		case err == nil:
			won++
		case errors.Is(err, errAlreadyPromoted):
			lost++
		default:
			t.Fatalf("claimPromotion(%s) error = %v", today, err)
		}
	}
	if won != 1 || lost != 1 {
		t.Errorf("two claims for %s: %d won, %d already promoted; want 1 and 1", today, won, lost)
	}
}

func TestPromoteRunsAgainTheNextDay(t *testing.T) {
	f := promotable(t)
	now := time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC)
	f.d.now = func() time.Time { return now }
	f.enqueue("first", backlogColumn, "high", time.Now().Add(-time.Hour))
	f.enqueue("second", backlogColumn, "low", time.Now())
	f.promote(false)
	f.kaneo.tasks["first"]["status"] = "done"
	now = now.Add(24 * time.Hour)
	f.promote(false)
	f.wantColumns(map[string]string{"second": authorColumn})
}

func TestPromoteClaimsTheDayItMovesIn(t *testing.T) {
	f := promotable(t)
	now := time.Date(2026, 11, 28, 23, 59, 0, 0, time.UTC)
	f.d.now = func() time.Time { return now }
	f.d.usage = func(context.Context) (claudeUsage, error) {
		now = now.Add(5 * time.Minute) // the probe runs past midnight
		return claudeUsage{FiveHour: 0.1, SevenDay: 0.1}, nil
	}
	f.enqueue("first", backlogColumn, "high", time.Now().Add(-time.Hour))
	f.enqueue("second", backlogColumn, "low", time.Now())
	f.promote(false)
	f.kaneo.tasks["first"]["status"] = "done"
	f.promote(false) // still 29 November, which the first pass claimed
	f.wantColumns(map[string]string{"first": "done", "second": backlogColumn})
}

// worked appends a card's history of being worked and failed back: To Do,
// In Progress, then Backlog.
func (f *fixture) worked(id string) {
	f.t.Helper()
	at := time.Now().Add(-30 * time.Minute)
	for _, column := range []string{authorColumn, strandedColumn, backlogColumn} {
		at = at.Add(time.Minute)
		f.kaneo.activity[id] = append(f.kaneo.activity[id], map[string]string{"type": "status_changed", "createdAt": at.Format(time.RFC3339Nano), "newStatus": column})
	}
}

func TestPromoteSkipsCardsThatWereWorkedEvenWithNoDispatcherRecords(t *testing.T) {
	f := promotable(t)
	f.enqueue("failed", backlogColumn, "urgent", time.Now().Add(-time.Hour))
	f.worked("failed") // no command or move record: archived, or from before promotion
	f.enqueue("fresh", backlogColumn, "low", time.Now())
	f.promote(false)
	f.wantColumns(map[string]string{"failed": backlogColumn, "fresh": authorColumn})
}

func TestPromoteSkipsACardWhoseMoveHasNoRecordedDestination(t *testing.T) {
	f := promotable(t)
	f.enqueue("unknown", backlogColumn, "urgent", time.Now().Add(-time.Hour))
	// Kaneo history from before move destinations were recorded.
	f.kaneo.activity["unknown"] = append(f.kaneo.activity["unknown"], map[string]string{"type": "status_changed", "createdAt": ago(time.Minute)})
	f.enqueue("fresh", backlogColumn, "low", time.Now())
	f.promote(false)
	f.wantColumns(map[string]string{"unknown": backlogColumn, "fresh": authorColumn})
}

func TestPromoteRetriesACardSentBackBeforeWorkStarted(t *testing.T) {
	f := promotable(t)
	now := time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC)
	f.d.now = func() time.Time { return now }
	f.enqueue("c", backlogColumn, "urgent", time.Now().Add(-time.Hour))
	f.promote(false)
	// A human pulls it back before the author picks it up.
	f.kaneo.tasks["c"]["status"] = backlogColumn
	f.kaneo.activity["c"] = append(f.kaneo.activity["c"], map[string]string{"type": "status_changed", "createdAt": time.Now().Add(time.Second).Format(time.RFC3339Nano), "newStatus": backlogColumn})
	now = now.Add(24 * time.Hour)
	f.promote(false)
	f.wantColumns(map[string]string{"c": authorColumn})
}

func TestBacklogMovesLeaveThePromotionStoreAlone(t *testing.T) {
	f := promotable(t)
	f.enqueue("failed", "in-progress", "urgent", time.Now().Add(-time.Hour))
	scope, err := f.d.projectScope(f.d.projects[0])
	if err != nil {
		t.Fatal(err)
	}
	work, err := f.d.taskWork(t.Context(), "failed", stage{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scope.moveTicket(t.Context(), "failed", "in-progress", "author-failed", work.enteredAt, false); err != nil {
		t.Fatalf("moveTicket(author-failed) error = %v", err)
	}
	promotions, err := loadStateMap(t.Context(), f.d.stateMaps, promotionMap)
	if err != nil {
		t.Fatal(err)
	}
	if len(promotions.Data) != 0 {
		t.Errorf("an author-failed move wrote %s: %v, want nothing", promotionMap, promotions.Data)
	}
}

func TestPromoteHoldsWhenTheChosenCardMovesDuringTheProbe(t *testing.T) {
	f := promotable(t)
	f.enqueue("c", backlogColumn, "medium", time.Now())
	f.d.usage = func(context.Context) (claudeUsage, error) {
		f.kaneo.mu.Lock()
		defer f.kaneo.mu.Unlock()
		f.kaneo.tasks["c"]["status"] = "done" // closed by hand meanwhile
		return claudeUsage{FiveHour: 0.1, SevenDay: 0.1}, nil
	}
	if _, err := f.d.promote(t.Context(), false); !errors.Is(err, errHeld) {
		t.Errorf("promote() error = %v, want a hold", err)
	}
	f.wantColumns(map[string]string{"c": "done"})
}

// racingMaps lets another replica write the promotion map just before this
// one's first update of it.
type racingMaps struct {
	typedcorev1.ConfigMapInterface
	once  sync.Once
	other func()
}

func (r *racingMaps) Update(ctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
	if cm.Name == promotionMap {
		r.once.Do(r.other)
	}
	return r.ConfigMapInterface.Update(ctx, cm, opts)
}

func TestClaimPromotionRereadsAfterAConflictingClaim(t *testing.T) {
	f := promotable(t)
	if err := f.d.claimPromotion(t.Context(), "2026-01-01", "earlier"); err != nil { // the map exists, so claims update it
		t.Fatal(err)
	}
	today := f.d.today()
	other := &dispatcher{stateMaps: f.d.stateMaps, now: f.d.now}
	f.d.stateMaps = &racingMaps{ConfigMapInterface: f.d.stateMaps, other: func() {
		if err := other.claimPromotion(t.Context(), today, "theirs"); err != nil {
			t.Errorf("other replica's claimPromotion(%s) error = %v", today, err)
		}
	}}
	if err := f.d.claimPromotion(t.Context(), today, "ours"); !errors.Is(err, errAlreadyPromoted) {
		t.Errorf("claimPromotion(%s) after a conflicting claim error = %v, want errAlreadyPromoted", today, err)
	}
}

func TestPromoteRouteNamesItselfForTheCronJob(t *testing.T) {
	f := promotable(t)
	if w := f.signed("/promote", ""); w.Body.String() != promoteAccepted+"\n" {
		t.Errorf("POST /promote body = %q, want %q", w.Body.String(), promoteAccepted+"\n")
	}
	// A dispatcher from before promotion answers through its webhook route.
	if w := f.signed("/", ""); w.Body.String() == promoteAccepted+"\n" {
		t.Error("the webhook route answers like /promote, so the CronJob cannot tell them apart")
	}
}

func TestPromoteLeavesTheCommandStoreReadableByOlderDispatchers(t *testing.T) {
	f := promotable(t)
	f.enqueue("c", backlogColumn, "medium", time.Now())
	f.promote(false)
	cm, err := f.d.commandStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// Before this change, stageAvailable skipped only these two prefixes and
	// read every other key as a command.
	for key := range cm.Data {
		if strings.HasPrefix(key, "move.") || strings.HasPrefix(key, "reverted.") {
			continue
		}
		if _, err := readCommand(cm, key); err != nil {
			t.Errorf("command store key %q is unreadable as a command: %v", key, err)
		}
	}
}

func TestPromoteSkipsACardNothingDates(t *testing.T) {
	f := promotable(t)
	f.enqueue("undated", backlogColumn, "urgent", time.Now())
	f.kaneo.activity["undated"] = nil
	delete(f.kaneo.tasks["undated"], "createdAt")
	f.enqueue("dated", backlogColumn, "low", time.Now())
	f.promote(false)
	f.wantColumns(map[string]string{"undated": backlogColumn, "dated": authorColumn})
}

func TestPromoteSkipsCardsThatAreNotFreshStandaloneWork(t *testing.T) {
	f := promotable(t)
	f.d.defaultBackend = jobBackend
	f.enqueue("session", backlogColumn, "urgent", time.Now())
	f.kaneo.labels["session"] = append(f.kaneo.labels["session"], "backend:session")
	f.enqueue("manual", backlogColumn, "urgent", time.Now())
	f.kaneo.labels["manual"] = append(f.kaneo.labels["manual"], manualLabel)
	f.enqueue("unlabelled", backlogColumn, "urgent", time.Now())
	f.kaneo.labels["unlabelled"] = nil
	f.enqueue("foreign", backlogColumn, "urgent", time.Now())
	f.kaneo.labels["foreign"] = []string{"repo:SomeoneElse/repo"}
	f.enqueue("failed", backlogColumn, "urgent", time.Now())
	f.worked("failed")
	f.enqueue("parent", backlogColumn, "urgent", time.Now())
	f.enqueue("child", backlogColumn, "urgent", time.Now())
	f.kaneo.relations = []taskRelation{{Type: "subtask", Source: "parent", Target: "child"}}
	f.enqueue("fresh", backlogColumn, "low", time.Now())

	f.promote(false)
	f.wantColumns(map[string]string{
		"fresh": authorColumn, "manual": backlogColumn, "unlabelled": backlogColumn, "foreign": backlogColumn,
		"failed": backlogColumn, "parent": backlogColumn, "child": backlogColumn, "session": backlogColumn,
	})
}

func TestPromoteWithNoEligibleCardLeavesThePodsAsleep(t *testing.T) {
	f := promotable(t)
	f.enqueue("manual", backlogColumn, "urgent", time.Now())
	f.kaneo.labels["manual"] = append(f.kaneo.labels["manual"], manualLabel)
	if _, err := f.d.promote(t.Context(), false); !errors.Is(err, errHeld) {
		t.Errorf("promote() error = %v, want a hold", err)
	}
	f.wantUntouched()
}

func TestPromoteDryRunClaimsAndMovesNothing(t *testing.T) {
	f := promotable(t)
	f.enqueue("c", backlogColumn, "medium", time.Now())
	f.promote(true)
	f.wantColumns(map[string]string{"c": backlogColumn})
	if f.kaneo.puts != 0 {
		t.Errorf("dry run made %d moves, want 0", f.kaneo.puts)
	}
	f.promote(false)
	f.wantColumns(map[string]string{"c": authorColumn})
}

func TestPromoteRouteRequiresSignature(t *testing.T) {
	f := promotable(t)
	f.enqueue("c", backlogColumn, "medium", time.Now())
	if w := f.post("/promote", ""); w.Code != 401 {
		t.Errorf("unsigned POST /promote = %d, want 401", w.Code)
	}
	f.wantColumns(map[string]string{"c": backlogColumn})
	if w := f.signed("/promote", ""); w.Code != 202 {
		t.Errorf("signed POST /promote = %d, want 202", w.Code)
	}
	f.wantColumns(map[string]string{"c": authorColumn})
}

func TestPromoteHoldsWhenAnotherBoardIsBusy(t *testing.T) {
	f := promotable(t)
	f.addProject("second")
	f.enqueue("waiting", backlogColumn, "urgent", time.Now())
	f.enqueueProject("second", "working", "in-review", "low", time.Now())
	f.promote(false)
	f.wantColumns(map[string]string{"waiting": backlogColumn})
	f.wantUntouched()
}

func TestPromotePicksTheBestCardAcrossBoards(t *testing.T) {
	f := promotable(t)
	f.addProject("second")
	base := time.Now().Add(-time.Hour)
	f.enqueue("first-board-high", backlogColumn, "high", base)
	f.enqueueProject("second", "second-board-urgent", backlogColumn, "urgent", base.Add(time.Minute))
	f.enqueueProject("unlisted", "unlisted-urgent", backlogColumn, "urgent", base.Add(-time.Hour))
	f.promote(false)
	f.wantColumns(map[string]string{"second-board-urgent": authorColumn, "first-board-high": backlogColumn, "unlisted-urgent": backlogColumn})
}

func TestParseUsageReadsClaudeCodeEvent(t *testing.T) {
	u, err := parseUsage([]byte(capturedUsage + "\n"))
	if err != nil {
		t.Fatalf("parseUsage(captured) error = %v", err)
	}
	if basisPoints(u.FiveHour) != 6000 || basisPoints(u.SevenDay) != 5000 {
		t.Errorf("parseUsage(captured) = %+v, want five_hour 0.6, seven_day 0.5", u)
	}
}

func TestParseUsageRejectsIncompleteReports(t *testing.T) {
	for name, line := range map[string]string{
		"empty":             ``,
		"absent_share":      `{"type":"rate_limit_event","rate_limit_info":{"unifiedWindows":{"five_hour":{},"seven_day":{"utilization":0}}}}`,
		"another_event":     `{"type":"result"}`,
		"no_seven_day":      `{"type":"rate_limit_event","rate_limit_info":{"unifiedWindows":{"five_hour":{"utilization":0.1}}}}`,
		"negative":          `{"type":"rate_limit_event","rate_limit_info":{"unifiedWindows":{"five_hour":{"utilization":-1},"seven_day":{"utilization":0.1}}}}`,
		"percent_not_share": `{"type":"rate_limit_event","rate_limit_info":{"unifiedWindows":{"five_hour":{"utilization":60},"seven_day":{"utilization":50}}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			if u, err := parseUsage([]byte(line)); err == nil {
				t.Errorf("parseUsage(%q) = %+v, nil error; want error", line, u)
			}
		})
	}
}

func TestBacklogPromotedEventOnlyLeavesBacklog(t *testing.T) {
	if got, err := fsmEvent(t.Context(), newTicketFSM(backlogColumn), "backlog-promoted"); err != nil || got != authorColumn {
		t.Errorf("backlog-promoted from backlog = %q, %v; want %q, nil", got, err, authorColumn)
	}
	if _, err := fsmEvent(t.Context(), newTicketFSM("in-review"), "backlog-promoted"); err == nil {
		t.Error("backlog-promoted from in-review error = nil, want error")
	}
}

func TestPromoteQueuesUnknownPriorityLast(t *testing.T) {
	t.Run("behind_no_priority", func(t *testing.T) {
		f := promotable(t)
		f.enqueue("unknown", backlogColumn, "someday", time.Now().Add(-time.Hour))
		f.enqueue("none", backlogColumn, "", time.Now())
		f.promote(false)
		f.wantColumns(map[string]string{"none": authorColumn, "unknown": backlogColumn})
	})
	t.Run("still_promoted_alone", func(t *testing.T) {
		f := promotable(t)
		f.enqueue("unknown", backlogColumn, "someday", time.Now())
		f.promote(false)
		f.wantColumns(map[string]string{"unknown": authorColumn})
	})
}

func TestPromotePassesOverACardWhoseLastMoveIsUnresolved(t *testing.T) {
	f := promotable(t)
	f.enqueue("stuck", backlogColumn, "urgent", time.Now().Add(-time.Hour))
	work, err := f.d.cardHistory(t.Context(), "stuck")
	if err != nil {
		t.Fatal(err)
	}
	// A move out of Backlog was claimed at this visit and never confirmed.
	f.saveRecord(moveKey("stuck"), &workflowMove{Task: "stuck", From: backlogColumn, To: authorColumn, Visit: work.enteredAt})
	f.enqueue("next", backlogColumn, "low", time.Now())
	f.promote(false)
	f.wantColumns(map[string]string{"stuck": backlogColumn, "next": authorColumn})
}

func TestClaimPromotionNeverMovesTheDayBackwards(t *testing.T) {
	f := promotable(t)
	if err := f.d.claimPromotion(t.Context(), "2026-11-29", "today"); err != nil {
		t.Fatal(err)
	}
	// A replica whose clock still reads yesterday.
	if err := f.d.claimPromotion(t.Context(), "2026-11-28", "late"); !errors.Is(err, errAlreadyPromoted) {
		t.Errorf("claimPromotion(2026-11-28) after 2026-11-29 error = %v, want errAlreadyPromoted", err)
	}
}

func TestWorkedBeforeFollowsTheFlowsColumnOrder(t *testing.T) {
	flow, err := resolveFlow("default", 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name         string
		destinations []string
		worked       bool
	}{
		{name: "never_moved"},
		{name: "intake_only", destinations: []string{authorColumn, backlogColumn}},
		{name: "started", destinations: []string{authorColumn, strandedColumn, backlogColumn}, worked: true},
		{name: "parked", destinations: []string{"needs-human-review", backlogColumn}, worked: true},
		{name: "unrecorded_destination", destinations: []string{""}, worked: true},
		{name: "column_the_flow_does_not_know", destinations: []string{"icebox"}, worked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := flow.workedBefore(workState{destinations: tc.destinations}); got != tc.worked {
				t.Errorf("workedBefore(%q) = %v, want %v", tc.destinations, got, tc.worked)
			}
		})
	}
}

func TestPromoteRechecksTheChosenCardsGateBeforeClaiming(t *testing.T) {
	f := promotable(t)
	f.enqueue("c", backlogColumn, "medium", time.Now())
	f.d.usage = func(context.Context) (claudeUsage, error) {
		f.kaneo.mu.Lock()
		defer f.kaneo.mu.Unlock()
		f.kaneo.labels["c"] = append(f.kaneo.labels["c"], manualLabel) // marked manual meanwhile
		return claudeUsage{FiveHour: 0.1, SevenDay: 0.1}, nil
	}
	if _, err := f.d.promote(t.Context(), false); !errors.Is(err, errHeld) {
		t.Errorf("promote() error = %v, want a hold", err)
	}
	f.wantColumns(map[string]string{"c": backlogColumn})
	if last, err := f.d.lastPromotion(t.Context()); err != nil || last.Day != "" {
		t.Errorf("lastPromotion() = %+v, %v; want no claim spent on an ineligible card", last, err)
	}
}
