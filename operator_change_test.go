package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/hiddeco/sshsig"
	"golang.org/x/crypto/ssh"
)

// Exercise the operator endpoint, real command transitions and the existing
// sequential parent with the token-mount correction from homelab PR 218.
func TestOperatorRevisionOfSequentialChild(t *testing.T) {
	for _, scenario := range []string{"merge", "fix only after manual hold", "new risk", "out of scope", "check superseded", "different visit"} {
		t.Run(scenario, func(t *testing.T) {
			f := workflowFixture(t)
			ctx := t.Context()
			step := func() {
				t.Helper()
				if _, err := f.d.readWorkflow().workflowParent(ctx, "parent", []string{"a", "b", "c"}, false); err != nil {
					t.Fatal(err)
				}
			}
			step()
			repo := "TestOwner/testrepo"
			old, newHead := strings.Repeat("a", 40), strings.Repeat("b", 40)
			pr := openPR(old)[0]
			pr["head"].(map[string]any)["ref"] = "fix/a"
			pr["base"] = map[string]any{"ref": "main", "repo": map[string]string{"full_name": repo}}
			f.github.prs["TestOwner:fix/a"] = []map[string]any{pr}
			issue := func(column string) (*workerCommand, error) {
				st, _ := sweeps(column)
				work, err := f.d.taskWork(ctx, "a", st)
				if err != nil {
					return nil, err
				}
				return f.d.issueCommand(ctx, "a", repo, column, st, work)
			}
			mustIssue := func(column string) *workerCommand {
				t.Helper()
				cmd, err := issue(column)
				if err != nil {
					t.Fatal(err)
				}
				return cmd
			}
			report := func(cmd *workerCommand, event string) error {
				return f.d.acceptReport(ctx, workerReport{Task: "a", Command: cmd.ID, Event: event, PromptDigest: cmd.Prompt.Digest, PR: 1, SHA: newHead})
			}
			mustReport := func(cmd *workerCommand, event string) {
				t.Helper()
				if err := report(cmd, event); err != nil {
					t.Fatal(event, err)
				}
			}
			manualHold := scenario == "fix only after manual hold"
			origin := mustIssue("to-do")
			mustReport(origin, "author-started")
			if manualHold {
				// Moving the ticket fences reports but cannot stop the worker.
				f.kaneo.tasks["a"]["status"] = "needs-human-review"
				f.moved("a", 0)
				job := testLaunch(t, "a").render(origin)
				job.Namespace = testNamespace
				if err := f.cluster.Tracker().Add(job); err != nil {
					t.Fatal(err)
				}
			} else {
				mustReport(origin, "author-blocked")
			}
			hold, err := f.d.cardHistory(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			req := changeRequest{Criteria: criteriaHash(promptTask{}), Project: "proj", Task: "a", Command: origin.ID, Repo: repo, PR: 1, Head: old, Hold: hold.enteredAt, Change: "Mount the in-cluster token only in the worker.", Paths: []string{"worker/job.yaml"}, Workflows: []string{"verify.yml"}, Merge: !manualHold}
			signer := func() ssh.Signer {
				_, priv, err := ed25519.GenerateKey(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				s, err := ssh.NewSignerFromKey(priv)
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			operator := signer()
			signEnvelope := func(key ssh.Signer, namespace string, value any) string {
				t.Helper()
				raw, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				sig, err := sshsig.Sign(bytes.NewReader(raw), key, sshsig.HashSHA512, namespace)
				if err != nil {
					t.Fatal(err)
				}
				env, err := json.Marshal(map[string]string{"request": string(raw), "signature": string(sshsig.Armor(sig))})
				if err != nil {
					t.Fatal(err)
				}
				return string(env)
			}
			signed := func(key ssh.Signer) string { return signEnvelope(key, changeNamespace, req) }
			check := "success"
			runStatus := "completed"
			gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasPrefix(r.URL.Path, "/users/"):
					_ = json.NewEncoder(w).Encode([]map[string]string{{"key": string(ssh.MarshalAuthorizedKey(operator.PublicKey()))}})
				case strings.Contains(r.URL.Path, "/compare/"):
					path := req.Paths[0]
					if scenario == "out of scope" {
						path = "infra/rbac.yaml"
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"status": "ahead", "behind_by": 0, "files": []map[string]string{{"filename": path}}})
				case strings.Contains(r.URL.Path, "/contents/"):
					_ = json.NewEncoder(w).Encode(map[string]string{"sha": "workflow-blob"})
				case strings.Contains(r.URL.Path, "/actions/workflows/"):
					_ = json.NewEncoder(w).Encode(map[string]any{"workflow_runs": []map[string]any{{"id": 123, "status": runStatus, "conclusion": check, "path": ".github/workflows/verify.yml", "head_sha": newHead, "head_repository": map[string]string{"full_name": repo}, "pull_requests": []map[string]int{{"number": 1}}}}})
				default:
					f.github.ServeHTTP(w, r)
				}
			}))
			defer gh.Close()
			f.d.githubURL = gh.URL
			if scenario == "merge" {
				prep := f.post("/operator-change/prepare", signEnvelope(operator, changeNamespace+"-prepare", map[string]string{"task": "a"}))
				var target changeRequest
				if prep.Code != 200 || json.Unmarshal(prep.Body.Bytes(), &target) != nil || target.Head != old || target.Criteria != req.Criteria || !target.Hold.Equal(req.Hold) || target.Command != origin.ID {
					t.Fatalf("prepare: %d %s", prep.Code, prep.Body.String())
				}
				f.kaneo.tasks["a"]["title"] = "new scope"
				if w := f.post("/operator-change", signed(operator)); w.Code != 409 {
					t.Fatal("signed old scope accepted")
				}
				delete(f.kaneo.tasks["a"], "title")
			}
			if w := f.post("/operator-change", signed(signer()), "Authorization", "Bearer testkey"); w.Code != 403 {
				t.Fatalf("accepted nonoperator: %d %s", w.Code, w.Body.String())
			}
			req.Hold = req.Hold.Add(-time.Second)
			if w := f.post("/operator-change", signed(operator)); w.Code != 409 {
				t.Fatalf("stale hold: %d", w.Code)
			}
			req.Hold = hold.enteredAt
			body := signed(operator)
			if manualHold {
				if w := f.post("/operator-change", body); w.Code != http.StatusConflict {
					t.Fatalf("revision while author Job active: %d %s", w.Code, w.Body.String())
				}
				current, err := f.d.lastCommand(ctx, "a")
				if err != nil {
					t.Fatalf("read original author command: %v", err)
				}
				if current == nil {
					t.Fatal("manual hold lost the author command")
				}
				if status := f.status("a"); current.ID != origin.ID || current.Phase != "running" || current.Change != nil || status != "needs-human-review" {
					t.Fatalf("held author: id=%q (want %q), phase=%q, signed change=%t, status=%v", current.ID, origin.ID, current.Phase, current.Change != nil, status)
				}
				f.finishJobDelete(jobName(origin))
			}
			deliver := func() {
				t.Helper()
				if w := f.post("/operator-change", body); w.Code != 202 {
					t.Fatalf("request: %d %s", w.Code, w.Body.String())
				}
			}
			deliver()
			puts := f.kaneo.puts
			deliver()
			if f.kaneo.puts != puts {
				t.Fatal("duplicate move")
			}
			if scenario == "different visit" {
				f.kaneo.activity["a"] = append(f.kaneo.activity["a"], map[string]string{"type": "status_changed", "createdAt": time.Now().UTC().Format(time.RFC3339Nano), "newStatus": "backlog"}, map[string]string{"type": "status_changed", "createdAt": time.Now().UTC().Format(time.RFC3339Nano), "newStatus": "to-do"})
				if _, err := issue("to-do"); err == nil || f.kaneo.tasks["a"]["status"] != "needs-human-review" {
					t.Fatal("consumed a decision from a different visit")
				}
				return
			}
			author := mustIssue("to-do")
			if author.Prompt.Template != "rework" || !strings.Contains(author.Prompt.Payload, req.Change) {
				t.Fatal("missing bounded revision prompt")
			}
			mustReport(author, "author-started")
			pr["head"].(map[string]any)["sha"] = newHead
			if scenario == "merge" {
				// A stale author can resume a pushed in-scope checkpoint.
				f.d.stale = -time.Second
				author = mustIssue("in-progress")
				mustReport(author, "author-started")
			}
			mustReport(author, "author-succeeded")
			if scenario == "out of scope" {
				if _, err := issue("in-review"); err == nil || f.kaneo.tasks["a"]["status"] != "needs-human-review" {
					t.Fatal("scope expansion allowed")
				}
				return
			}
			tester := mustIssue("in-review")
			mustReport(tester, "test-started")
			mustReport(tester, "test-succeeded")
			if scenario == "merge" {
				runStatus = "in_progress"
				if _, err := issue("mergeable"); err == nil || f.kaneo.tasks["a"]["status"] != "mergeable" {
					t.Fatal("pending CI failed to wait")
				}
				runStatus = "completed"
			}
			panel := mustIssue("mergeable")
			if got := strings.Contains(reviewPayload(t, panel.Prompt).Instructions, "The panel may return MERGE for that finding"); got != req.Merge {
				t.Fatal("panel did not receive the signed risk scope")
			}
			mustReport(panel, "merge-started")
			if scenario == "new risk" {
				mustReport(panel, "merge-blocked")
			} else {
				if scenario == "check superseded" {
					check = "failure"
				}
				err := report(panel, "merge-authorize")
				if scenario == "merge" {
					if err != nil {
						t.Fatal(err)
					}
					if err := report(panel, "merge-authorize"); err == nil {
						t.Fatal("duplicate merge authorization")
					}
					pr["merged_at"] = time.Now().UTC().Format(time.RFC3339)
					pr["state"] = "closed"
					mustReport(panel, "merge-succeeded")
					step()
					puts = f.kaneo.puts
					deliver()
					step()
					if f.kaneo.puts != puts || f.kaneo.tasks["a"]["status"] != "done" || f.kaneo.tasks["b"]["status"] != "to-do" || f.kaneo.tasks["c"]["status"] != "backlog" {
						t.Fatal("parent released wrong child or duplicated move")
					}
					return
				}
				if err == nil {
					t.Fatal("unexpected merge authorization")
				}
			}
			deliver()
			if f.kaneo.tasks["a"]["status"] != "needs-human-review" || f.kaneo.tasks["b"]["status"] != "backlog" {
				t.Fatal("new decision should be required")
			}
		})
	}
}
