package main

import (
	"encoding/json"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/ChristopherScot/kaneo-dispatcher/internal/protocol"
)

func testReviewProfiles(t *testing.T, name, source string) map[string]reviewProfile {
	t.Helper()
	profiles, err := loadReviewProfiles(fstest.MapFS{"review-profiles/" + name + ".yaml": &fstest.MapFile{Data: []byte(source)}})
	if err != nil {
		t.Fatal(err)
	}
	return profiles
}

func TestReviewProfileValidation(t *testing.T) {
	for _, tc := range []struct{ name, filename, source string }{
		{"empty profile", "sample", `reviewers: []`},
		{"unknown top-level field", "sample", "reviewers: []\nreviewer: typo"},
		{"unknown reviewer field", "sample", "reviewers:\n- agent: systems-engineer\n  prompts: typo"},
		{"empty agent", "sample", "reviewers:\n- agent: ''\n  prompt: Review it"},
		{"path-like agent", "sample", "reviewers:\n- agent: ../systems-engineer\n  prompt: Review it"},
		{"duplicate agent", "sample", "reviewers:\n- agent: systems-engineer\n  prompt: First\n- agent: systems-engineer\n  prompt: Second"},
		{"duplicate key", "sample", "reviewers:\n- agent: systems-engineer\n  prompt: First\n  prompt: Second"},
		{"empty assignment", "sample", "reviewers:\n- agent: systems-engineer\n  prompt: '  '"},
		{"unknown placeholder", "sample", "reviewers:\n- agent: systems-engineer\n  prompt: Check {{unknown}}"},
		{"panel recursion", "sample", "reviewers:\n- agent: systems-engineer\n  prompt: Check {{review_panel}}"},
		{"extra document", "sample", "reviewers:\n- agent: systems-engineer\n  prompt: Review it\n---\n{}"},
		{"extra empty document", "sample", "reviewers:\n- agent: systems-engineer\n  prompt: Review it\n---"},
		{"reserved name", "general", "reviewers:\n- agent: systems-engineer\n  prompt: Review it"},
		{"invalid name", "Bad Name", "reviewers:\n- agent: systems-engineer\n  prompt: Review it"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadReviewProfiles(fstest.MapFS{"review-profiles/" + tc.filename + ".yaml": &fstest.MapFile{Data: []byte(tc.source)}})
			if err == nil {
				t.Fatal("invalid profile accepted")
			}
		})
	}
}

func TestStartupRejectsUnknownReviewProfile(t *testing.T) {
	t.Setenv("KANEO_WEBHOOK_SECRET", "test")
	t.Setenv("KANEO_API_KEY", "test")
	t.Setenv("AUTOPROMOTE_MIN_REMAINING", "0.5")
	t.Setenv("KANEO_PROJECT_ID", "")
	t.Setenv("KANEO_PROJECTS", `[{"id":"proj","reviewProfile":"missing"}]`)
	_, err := fromEnv()
	if err == nil || !strings.Contains(err.Error(), `project "proj": unknown review profile "missing"`) {
		t.Fatalf("fromEnv()=%v, want unknown profile before client initialization", err)
	}
	projects, err := parseProjects(`[{"id":"proj","reviewProfile":"pokemon"}]`, "")
	if err != nil || projects[0].ReviewProfile != "pokemon" {
		t.Fatalf("parseProjects()=%v, %v", projects, err)
	}
	defaults, err := parseProjects("", "proj")
	if err != nil || defaults[0].ReviewProfile != generalReviewProfile {
		t.Fatalf("legacy default=%v, %v", defaults, err)
	}
}

func reviewPayload(t *testing.T, prompt *commandPrompt) promptPayload {
	t.Helper()
	var payload promptPayload
	if err := json.Unmarshal([]byte(prompt.Payload), &payload); err != nil {
		t.Fatal(err)
	}
	return payload
}

func TestProjectReviewProfileChangesOnlyMergeInstructions(t *testing.T) {
	f := newFixture(t)
	f.stale("mergeable")
	f.kaneo.activity["t1"] = []map[string]string{}
	custom, err := f.d.dispatcher.projectScope(projectConfig{ID: "proj", Flow: "default", ReviewProfile: "pokemon"})
	if err != nil {
		t.Fatal(err)
	}
	for _, stage := range []string{"author", "test", "merge"} {
		normal, err := f.d.snapshotPrompt(t.Context(), "t1", "TestOwner/testrepo", stage)
		if err != nil {
			t.Fatal(err)
		}
		specific, err := custom.snapshotPrompt(t.Context(), "t1", "TestOwner/testrepo", stage)
		if err != nil {
			t.Fatal(err)
		}
		if stage != "merge" {
			if *normal != *specific {
				t.Fatalf("profile altered %s prompt", stage)
			}
			continue
		}
		general := reviewPayload(t, normal)
		pokemon := reviewPayload(t, specific)
		if !strings.Contains(general.Instructions, generalReviewPanel) {
			t.Fatal("general lost existing Go/non-Go panel")
		}
		if strings.Contains(pokemon.Instructions, "go-idioms-reviewer") || !strings.Contains(pokemon.Instructions, "Focus on user-visible correctness") || !strings.Contains(pokemon.Instructions, "Focus on whether domain rules") {
			t.Fatal("custom assignments or selected panel incorrect")
		}
		for _, text := range []string{"full original charter", "references are unavailable", "VERDICT: NO-MERGE", "VERDICT: MERGE", "VERDICT: RISKY"} {
			if !strings.Contains(general.Instructions, text) || !strings.Contains(pokemon.Instructions, text) {
				t.Fatalf("missing shared review contract %q", text)
			}
		}
		if normal.Digest == specific.Digest || normal.TemplateDigest == specific.TemplateDigest {
			t.Fatal("profile not covered by prompt hashes")
		}
		if strings.Index(pokemon.Instructions, "pragmatic-programmer-reviewer") > strings.Index(pokemon.Instructions, "philosophy-of-software-design-reviewer") {
			t.Fatal("reviewer order changed")
		}
	}
}

func TestReviewProfileSnapshotSurvivesReconfigurationAndCleanup(t *testing.T) {
	f := newFixture(t)
	f.stale("mergeable")
	original, err := f.d.dispatcher.projectScope(projectConfig{ID: "proj", Flow: "default", ReviewProfile: "pokemon"})
	if err != nil {
		t.Fatal(err)
	}
	f.d = original
	command := commandFor(t, f, "mergeable")
	frozen := *command.Prompt
	name, hash := command.ReviewProfile, command.ReviewProfileDigest
	if name != "pokemon" || hash != f.d.reviewProfiles["pokemon"].digest {
		t.Fatalf("command metadata: %q %q", name, hash)
	}
	// A replacement process has only the built-in catalog and a changed project
	// selection. Neither fetching nor reporting an issued command consults it.
	profiles, err := loadReviewProfiles(fstest.MapFS{})
	if err != nil {
		t.Fatal(err)
	}
	replacement := &dispatcher{owner: f.d.owner, apiKey: f.d.apiKey, stateMaps: f.d.stateMaps, kaneoURL: f.d.kaneoURL, githubURL: f.d.githubURL, client: f.d.client, ghToken: f.d.ghToken, branchPrefix: f.d.branchPrefix, projects: []projectConfig{{ID: "proj", Flow: "default", ReviewProfile: "general"}}, reviewProfiles: profiles}
	raw, err := json.Marshal(protocol.Request{Version: 1, Task: "t1", Command: command.ID})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/worker-command", strings.NewReader(string(raw)))
	req.Header.Set("Authorization", "Bearer testkey")
	response := httptest.NewRecorder()
	replacement.mux().ServeHTTP(response, req)
	var fetched protocol.Command
	if response.Code != 200 || json.Unmarshal(response.Body.Bytes(), &fetched) != nil || fetched.Prompt != frozen {
		t.Fatalf("frozen prompt changed across restart: %d %s", response.Code, response.Body.String())
	}
	report := workerReport{Task: "t1", Command: command.ID, Event: "merge-started", PromptDigest: frozen.Digest}
	if err := replacement.acceptReport(t.Context(), report); err != nil {
		t.Fatal(err)
	}
	report.Event = "merge-blocked"
	if err := replacement.acceptReport(t.Context(), report); err != nil {
		t.Fatal(err)
	}
	cm, err := replacement.commandStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	completed, err := readCommand(cm, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if completed.Prompt.Payload != "" || completed.ReviewProfile != name || completed.ReviewProfileDigest != hash {
		t.Fatalf("cleanup lost provenance: %+v", completed)
	}
	if f.kaneo.tasks["t1"]["status"] != "needs-human-review" {
		t.Fatal("completion did not use existing flow")
	}
	// New work resolves the replacement catalog, even though the old scope still
	// contains the original immutable profile value.
	next, err := replacement.projectScope(replacement.projects[0])
	if err != nil {
		t.Fatal(err)
	}
	prompt, err := next.snapshotPrompt(t.Context(), "t1", "TestOwner/testrepo", "merge")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(reviewPayload(t, prompt).Instructions, generalReviewPanel) {
		t.Fatal("new command did not pick up changed profile")
	}
}

func TestLegacyReviewCommandNeedsNoProfileMetadata(t *testing.T) {
	f := newFixture(t)
	f.stale("mergeable")
	command := commandFor(t, f, "mergeable")
	cm, err := f.d.commandStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	command.ReviewProfile, command.ReviewProfileDigest = "", ""
	if err := f.d.saveCommandRecord(t.Context(), cm, "t1", command); err != nil {
		t.Fatal(err)
	}
	if err := f.d.acceptReport(t.Context(), workerReport{Task: "t1", Command: command.ID, Event: "merge-started", PromptDigest: command.Prompt.Digest}); err != nil {
		t.Fatal(err)
	}
}

func TestOversizedReviewerAssignmentsCannotIssueCommand(t *testing.T) {
	f := newFixture(t)
	f.stale("mergeable")
	f.d.reviewProfiles = testReviewProfiles(t, "large", "reviewers:\n- agent: systems-engineer\n  prompt: "+strings.Repeat("x", maxPromptBytes))
	scope, err := f.d.dispatcher.projectScope(projectConfig{ID: "proj", Flow: "default", ReviewProfile: "large"})
	if err != nil {
		t.Fatal(err)
	}
	work, err := scope.taskWork(t.Context(), "t1", routes["mergeable"])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scope.issueCommand(t.Context(), "t1", "TestOwner/testrepo", "mergeable", routes["mergeable"], work); err == nil || !strings.Contains(err.Error(), "exceed") {
		t.Fatalf("oversized assignment: %v", err)
	}
	cm, err := scope.commandStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if cm.Data["t1"] != "" {
		t.Fatal("oversized command was saved")
	}
}

// This fixture bridges the main package's prompt assembly and the worker's real
// fetch/render path. Updating either side requires the other side to accept it.
var updateReviewProfileFixture = flag.Bool("update-review-profile-fixture", false, "update the dispatcher/worker review profile compatibility fixture")

func TestReviewProfileWorkerFixture(t *testing.T) {
	t.Setenv("KANEO_WEB_URL", "https://kaneo.home.chrisscotmartin.com")
	f := newFixture(t)
	f.stale("mergeable")
	f.kaneo.activity["t1"] = []map[string]string{}
	f.kaneo.tasks["t1"]["description"] = "Keep ticket {{repo}} and $TICKET literal."
	f.d.reviewProfiles = testReviewProfiles(t, "compatibility", `reviewers:
  - agent: systems-engineer
    prompt: |
      Review repo {{repo}}, task {{task}}, branch {{branch}}, head {{head_sha}}, PR {{pr}}.
      Board: {{board_url}}. Workspace: {{workspace}}. Verdict: {{verdict_file}}.
      Preserve $KEEP_LITERAL and inspect interrupted work.
`)
	scope, err := f.d.dispatcher.projectScope(projectConfig{ID: "proj", Flow: "default", ReviewProfile: "compatibility"})
	if err != nil {
		t.Fatal(err)
	}
	prompt, err := scope.snapshotPrompt(t.Context(), "t1", "TestOwner/testrepo", "merge")
	if err != nil {
		t.Fatal(err)
	}
	command := protocol.Command{Version: protocol.Version, Task: "t1", Command: "profile-fixture", Repo: "TestOwner/testrepo", Stage: "merge", Prompt: *prompt}
	raw, err := json.MarshalIndent(command, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	const filename = "testdata/review-profile-command.json"
	if *updateReviewProfileFixture {
		if err := os.WriteFile(filename, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	fixture, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal(err)
	}
	if string(fixture) != string(raw) {
		t.Fatal("worker fixture differs from assembled command; run go test -run '^TestReviewProfileWorkerFixture$' -update-review-profile-fixture")
	}
}
