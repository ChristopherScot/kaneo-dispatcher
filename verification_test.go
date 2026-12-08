package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCriteriaHashTrimsOnlyMarkdownEdges(t *testing.T) {
	hash := func(description string) string {
		raw, err := json.Marshal(description)
		if err != nil {
			t.Fatal(err)
		}
		return criteriaHash(promptTask{Title: "Ticket", Description: raw})
	}
	const criteria = "Acceptance criteria:\n- Pass"
	if hash("\t"+criteria+"\r\n") != hash(criteria) {
		t.Fatal("outer whitespace changed the criteria hash")
	}
	if hash("Acceptance criteria:\n\n- Pass") == hash(criteria) {
		t.Fatal("an internal blank line must change the criteria hash")
	}
}

func TestFreezeWorkerEvidenceAcrossReview(t *testing.T) {
	f := newFixture(t)
	p := promptPayload{Repo: "ChristopherScot/homelab", PR: 243, HeadSHA: "head", BaseSHA: "base", Task: promptTask{Title: "Verify worker access", Description: json.RawMessage(`"read only"`)}}
	link := "https://github.com/ChristopherScot/homelab/actions/runs/42"
	evidence := ciEvidence{1, p.Repo, p.HeadSHA, "sha256:" + strings.Repeat("c", 64), link, map[string]string{"admitted-credentials": "passed", "pod-wide-mount-regression": "passed", "container-credentials": "passed", "dispatcher-recovery": "skipped"}}
	var archive bytes.Buffer
	z := zip.NewWriter(&archive)
	file, err := z.Create("worker-job-evidence.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.NewEncoder(file).Encode(evidence); err != nil {
		t.Fatal(err)
	}
	if err = z.Close(); err != nil {
		t.Fatal(err)
	}
	changedVerifier := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		switch {
		case strings.HasSuffix(path, "/files"):
			fmt.Fprint(w, `[{"filename":"claude-pods/worker/job.yaml"}]`)
		case strings.Contains(path, "/contents/"):
			sha := "trusted"
			if changedVerifier && r.URL.Query().Get("ref") == "head" {
				sha = "different"
			}
			json.NewEncoder(w).Encode(map[string]string{"sha": sha})
		case strings.HasSuffix(path, "/runs"):
			fmt.Fprint(w, `{"workflow_runs":[{"id":42,"status":"completed","conclusion":"success","path":".github/workflows/verify-worker-job.yml","head_sha":"head","head_repository":{"full_name":"ChristopherScot/homelab"},"pull_requests":[{"number":243}]}]}`)
		case strings.HasSuffix(path, "/artifacts"):
			fmt.Fprint(w, `{"artifacts":[{"id":12,"name":"worker-job-evidence","size_in_bytes":300}]}`)
		case strings.HasSuffix(path, "/12/zip"):
			w.Write(archive.Bytes())
		default:
			t.Errorf("unexpected request %s", path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	f.d.githubURL = server.URL
	command := func(stage string) *workerCommand {
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		return &workerCommand{Stage: stage, Prompt: &commandPrompt{Payload: string(raw)}}
	}
	ctx := context.Background()
	test := command("test")
	if err := f.d.bindVerification(ctx, test, nil); err != nil {
		t.Fatal(err)
	}
	test.Outcome = "test-succeeded"
	review := command("merge")
	if err := f.d.bindVerification(ctx, review, test); err != nil {
		t.Fatal(err)
	}
	if review.Prompt.Payload != test.Prompt.Payload || !strings.Contains(reviewPayload(t, review.Prompt).Instructions, link) {
		t.Fatal("review lost the verified CI result")
	}
	p.Task.Description = json.RawMessage(`"different scope"`)
	if err := f.d.bindVerification(ctx, command("merge"), test); !errors.Is(err, errCriteriaChanged) {
		t.Fatalf("accepted changed criteria: %v", err)
	}
	var hold evidenceHold
	changedVerifier = true
	if err := f.d.bindVerification(ctx, command("test"), nil); !errors.As(err, &hold) {
		t.Fatalf("trusted PR-modified verifier: %v", err)
	}
}

func TestChangedCriteriaRetestBeforePanel(t *testing.T) {
	f := newFixture(t)
	f.stale("in-review")
	ctx := t.Context()
	test := commandFor(t, f, "in-review")
	for _, event := range []string{"test-started", "test-succeeded"} {
		if err := f.d.acceptReport(ctx, workerReport{Task: "t1", Command: test.ID, PromptDigest: test.Prompt.Digest, Event: event}); err != nil {
			t.Fatal(err)
		}
	}
	f.kaneo.tasks["t1"]["description"] = "Updated acceptance criteria"
	stage, _ := sweeps("mergeable")
	work, err := f.d.taskWork(ctx, "t1", stage)
	if err != nil {
		t.Fatal(err)
	}
	if cmd, err := f.d.issueCommand(ctx, "t1", test.Repo, "mergeable", stage, work); cmd != nil || err == nil {
		t.Fatalf("issued stale review: %v, %v", cmd, err)
	}
	if got := f.kaneo.tasks["t1"]["status"]; got != "in-review" {
		t.Fatalf("card moved to %v", got)
	}
	next := commandFor(t, f, "in-review")
	payload := reviewPayload(t, next.Prompt)
	if next.Stage != "test" || payload.Reworks != 0 || string(payload.Task.Description) != `"Updated acceptance criteria"` {
		t.Fatal("expected a fresh test of the updated criteria without author rework")
	}
}

func TestVerifierRefusalTerminatesRunningCommand(t *testing.T) {
	for _, scenario := range []string{"test", "merge", "changed-head", "rework-note", "blocked-review", "failed-review", "stale-dependency"} {
		t.Run(scenario, func(t *testing.T) {
			stage := scenario
			if stage != "test" {
				stage = "merge"
			}
			f := newFixture(t)
			column := "in-review"
			if stage == "merge" {
				column = "mergeable"
			}
			f.stale(column)
			cmd := commandFor(t, f, column)
			if reportTo(t, f, cmd, stage+"-started") != 200 {
				t.Fatal("command did not start")
			}
			cm, err := f.d.commandStore(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			cmd, err = readCommand(cm, "t1")
			if err != nil {
				t.Fatal(err)
			}
			report := workerReport{Task: "t1", Command: cmd.ID, Event: "merge-authorize", PR: cmd.Verification.PR, SHA: cmd.Verification.Head}
			want := "needs-human-review"
			if stage == "test" {
				cmd.Verification.Evidence = &ciEvidence{RunURL: "https://github.com/Owner/repo/actions/runs/42", Checks: map[string]string{"container-credentials": "failed"}}
				if err := f.d.saveCommandRecord(t.Context(), cm, "t1", cmd); err != nil {
					t.Fatal(err)
				}
				report.Event = "test-succeeded"
				want = "to-do"
			} else if scenario == "changed-head" {
				f.github.prs["TestOwner:fix/t1"] = openPR("new-head")
			} else {
				want = "in-review"
				f.kaneo.tasks["t1"]["description"] = "changed while review was running"
				switch scenario {
				case "rework-note":
					report.Event, report.NoteKind, report.Message = "note", "rework", "Stale panel finding"
				case "blocked-review":
					report.Event = "merge-blocked"
				case "stale-dependency":
					report.Event = "merge-dependency"
				case "failed-review":
					report.Event = "merge-failed"
				}
			}
			if err := f.d.acceptReport(t.Context(), report); err == nil {
				t.Fatal("unsafe success acknowledged")
			}
			cm, err = f.d.commandStore(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			cmd, err = readCommand(cm, "t1")
			if err != nil {
				t.Fatal(err)
			}
			if want == "in-review" {
				if err := f.d.acceptReport(t.Context(), workerReport{Task: "t1", Command: cmd.ID, Event: "note", NoteKind: "rework", Message: "late finding"}); err == nil {
					t.Fatal("superseded panel charged author rework")
				}
				next := commandFor(t, f, want)
				if reviewPayload(t, next.Prompt).Reworks != 0 {
					t.Fatal("stale panel decision charged author rework")
				}
			}
			if cmd.Phase != "finished" || f.kaneo.tasks["t1"]["status"] != want || len(f.kaneo.artifacts) == 0 {
				t.Fatalf("refused success without terminal outcome: phase=%s column=%v", cmd.Phase, f.kaneo.tasks["t1"]["status"])
			}
		})
	}
}
