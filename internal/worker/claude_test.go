package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// logBuffer is read by tests while Claude's output goroutine is still
// writing to it.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}
func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func claudeFixture(t *testing.T, script string) (*runner, *logBuffer) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "claude"), []byte("#!/bin/sh\nset -eu\n"+script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	tokens := filepath.Join(dir, "tokens")
	if err := os.Mkdir(tokens, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"oauth-token", "oauth-token-personal"} {
		if err := os.WriteFile(filepath.Join(tokens, name), []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	archive := filepath.Join(dir, "archive")
	if err := os.Mkdir(archive, 0700); err != nil {
		t.Fatal(err)
	}
	var logs logBuffer
	cfg := Config{Task: "t1", Stage: "author", Command: "command1", Backend: "job", ClaudeTokenDir: tokens, Model: "preferred", Fallback: "fallback"}
	r := &runner{cfg: cfg, dir: dir, archive: archive, prompt: "Frozen {{literal}} $INPUT\nSecond line\n", log: newLogger(&logs, cfg)}
	r.payload.TimeoutSeconds = 5
	return r, &logs
}

func TestClaudeReplaysPromptAndArchivesQuotaRetry(t *testing.T) {
	for _, phase := range []string{"attempt", "probe"} {
		t.Run(phase, func(t *testing.T) {
			t.Setenv("QUOTA_PHASE", phase)
			r, logs := claudeFixture(t, `
cat > attempt-input
input=$(cat attempt-input)
if [ "$input" = 'Reply with exactly: OK' ]; then
 if [ "$QUOTA_PHASE" = probe ]; then
  printf '%s' '{"type":"result","is_error":true,"api_error":"usage_limit_reached","result":"quota"}'; exit 1
 fi
 printf '%s' '{"type":"result","is_error":false,"result":"OK"}'; exit
fi
cp attempt-input "$CLAUDE_CODE_OAUTH_TOKEN.prompt"
if [ "$CLAUDE_CODE_OAUTH_TOKEN" = oauth-token ]; then
 printf '%s' '{"type":"result","is_error":true,"api_error_status":429,"api_error":"usage_limit_reached","result":"quota oauth-token"}'; exit 1
fi
printf '%s' '{"type":"result","is_error":false,"result":"finished oauth-token-personal"}'
`)
			if phase == "probe" {
				r.cfg.Fallback = r.cfg.Model
			}
			out, err := r.claude(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if out != "finished [redacted]" {
				t.Fatalf("result=%q", out)
			}
			names := []string{"oauth-token-personal"}
			if phase == "attempt" {
				names = append(names, "oauth-token")
			}
			for _, name := range names {
				input, err := os.ReadFile(filepath.Join(r.dir, name+".prompt"))
				if err != nil {
					t.Fatal(err)
				}
				if string(input) != r.prompt {
					t.Fatalf("%s got changed prompt: %q", name, input)
				}
			}
			archives := []string{"claude-probe.result.json", "claude-personal.result.json"}
			if phase == "attempt" {
				archives = append(archives, "claude-work.result.json")
			}
			for _, name := range archives {
				raw, err := os.ReadFile(filepath.Join(r.archive, name))
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(string(raw), "oauth-token") {
					t.Fatalf("credential in %s", name)
				}
			}
			if strings.Contains(logs.String(), "oauth-token") {
				t.Fatal("credential in logs")
			}
			failed := "work"
			if phase == "probe" {
				failed = "probe"
			}
			for _, want := range []map[string]any{
				{"msg": "Claude attempt failed", "level": "WARN", "attempt": failed, "account": "work", "model": "preferred", "api_error": "usage_limit_reached"},
				{"msg": "Claude attempt started", "attempt": "personal", "account": "personal", "model": "preferred"},
			} {
				if logs.find(t, want) == nil {
					t.Errorf("log lacks %v:\n%s", want, logs.String())
				}
			}
		})
	}
}

// entries decodes the JSON log lines written so far. Tests assert on fields,
// not on the handler's byte layout.
func (b *logBuffer) entries(t *testing.T) []map[string]any {
	t.Helper()
	var entries []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(b.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

// find returns the first entry carrying every field in want.
func (b *logBuffer) find(t *testing.T, want map[string]any) map[string]any {
	t.Helper()
	for _, entry := range b.entries(t) {
		matched := true
		for key, value := range want {
			if entry[key] != value {
				matched = false
				break
			}
		}
		if matched {
			return entry
		}
	}
	return nil
}

// Every line carries the run's identity, and Claude's events reach the log
// while Claude is still running. The fake cannot finish until the test has
// seen its tool result in the log, so a worker that only logged the final
// result would hang here until the deadline. The token straddles two pipe
// reads and must still be redacted whole.
func TestClaudeStreamsRedactedEventsBeforeExit(t *testing.T) {
	r, logs := claudeFixture(t, successfulProbe+`
printf '%s' '{"type":"assistant","message":{"content":[{"type":"text","text":"Pushing with oauth-'
sleep 0.2
printf '%s\n' 'token-personal"},{"type":"tool_use","name":"Bash","input":{"command":"git push"}}]}}'
printf '%s\n' '{"type":"user","message":{"content":[{"type":"tool_result","content":"pushed","is_error":false}]}}'
printf '%s\n' '{"type":"user","message":{"content":[{"type":"tool_result","content":[{"type":"image","source":"data"}],"is_error":false}]}}'
printf '%s\n' '{"type":"assistant","message":{"content":{"shape":"unknown"}}}'
printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"thinking","thinking":"private"}]}}'
while [ ! -f go ]; do sleep 0.05; done
printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"done oauth-token-personal","num_turns":2,"duration_ms":5,"total_cost_usd":0.01}'
`)
	done := make(chan struct{})
	var out string
	var runErr error
	go func() {
		defer close(done)
		out, runErr = r.claude(t.Context())
	}()
	// A failed assertion below must not leave Claude writing into the
	// temporary directory while it is removed; the cancelled context ends it.
	t.Cleanup(func() { <-done })
	deadline := time.Now().Add(4 * time.Second)
	for logs.find(t, map[string]any{"msg": "Claude tool result"}) == nil {
		if time.Now().After(deadline) {
			t.Fatalf("Claude events were not streamed before exit:\n%s", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	early := logs.String()
	if err := os.WriteFile(filepath.Join(r.dir, "go"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	<-done
	if runErr != nil || out != "done [redacted]" {
		t.Fatalf("claude() = %q, %v; want %q, nil", out, runErr, "done [redacted]")
	}
	if strings.Contains(early, "oauth-token") {
		t.Fatalf("split credential leaked:\n%s", early)
	}
	identity := map[string]any{"task": "t1", "stage": "author", "command": "command1", "backend": "job", "attempt": "work", "account": "work", "model": "preferred"}
	for _, want := range []map[string]any{
		{"msg": "Claude attempt started", "attempt": "work"},
		{"msg": "Claude text", "text": "Pushing with [redacted]"},
		{"msg": "Claude tool call", "tool": "Bash", "input": `{"command":"git push"}`},
		{"msg": "Claude tool result", "is_error": false, "preview": "pushed"},
		{"msg": "Claude tool result", "is_error": false, "preview": `[{"type":"image","source":"data"}]`},
		{"msg": "Claude output", "text": `{"type":"assistant","message":{"content":{"shape":"unknown"}}}`},
		{"msg": "Claude content", "block_type": "thinking"},
		{"msg": "Claude result", "subtype": "success", "is_error": false, "turns": 2.0, "cost_usd": 0.01},
	} {
		entry := logs.find(t, want)
		if entry == nil {
			t.Errorf("log lacks %v:\n%s", want, logs.String())
			continue
		}
		for key, value := range identity {
			if entry[key] != value {
				t.Errorf("%v: %s = %v, want %v", want["msg"], key, entry[key], value)
			}
		}
		if _, ok := entry["host"]; !ok {
			t.Errorf("%v lacks host", want["msg"])
		}
	}
	raw, err := os.ReadFile(filepath.Join(r.archive, "claude-work.result.json"))
	if err != nil || !strings.Contains(string(raw), `done [redacted]`) || strings.Contains(string(raw), "tool_use") {
		t.Fatalf("archive should hold only the redacted final result: %s, %v", raw, err)
	}
}

// A complete result event followed by a hang is a cancelled run, not a
// success, and the events before the cancellation are already in the log.
func TestClaudeCancellationKeepsStreamedEventsAndFails(t *testing.T) {
	r, logs := claudeFixture(t, successfulProbe+`
printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"working"}]}}'
printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"VERDICT: MERGE"}'
sleep 30
`)
	r.payload.TimeoutSeconds = 1
	out, err := r.claude(t.Context())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("claude() = %q, %v; want context.DeadlineExceeded", out, err)
	}
	if logs.find(t, map[string]any{"msg": "Claude text", "attempt": "work", "text": "working"}) == nil {
		t.Fatalf("streamed text missing from log:\n%s", logs.String())
	}
}

// Claude's whole stream is bounded, not only each line: a run that keeps
// printing is stopped and fails even if it would end with a success result.
// The sleep makes a bound that reports without stopping Claude hit the
// fixture's deadline instead.
func TestClaudeStreamBeyondLimitFails(t *testing.T) {
	r, _ := claudeFixture(t, successfulProbe+fmt.Sprintf(`
head -c %d /dev/zero | tr '\0' x
sleep 30
printf '\n%%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"VERDICT: MERGE"}'
`, maxStream+1))
	out, err := r.claude(t.Context())
	// The attempt error carries redacted text, not the wrapped sentinel.
	want := fmt.Sprintf("%v: more than %d MiB", errOutputLimit, maxStream>>20)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("claude() = %q, %v; want error containing %q", out, err, want)
	}
}

func TestLineWriterSplitsAndBoundsLines(t *testing.T) {
	var got []string
	var truncated []bool
	w := &lineWriter{emit: func(line string, cut bool) { got = append(got, line); truncated = append(truncated, cut) }}
	for _, chunk := range []string{"first ", "line\nsecond\n\nthird", " part", "\n", strings.Repeat("x", maxLine+10), "tail\n", strings.Repeat("y", maxLine), "\nlast"} {
		if _, err := w.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	w.Flush()
	want := []string{"first line", "second", "", "third part", strings.Repeat("x", maxLine), strings.Repeat("y", maxLine), "last"}
	if !slices.Equal(got, want) {
		t.Errorf("lines = %q, want %q", clipAll(got), clipAll(want))
	}
	if wantCut := []bool{false, false, false, false, true, false, false}; !slices.Equal(truncated, wantCut) {
		t.Errorf("truncated = %v, want %v", truncated, wantCut)
	}
}

func TestClipBacksUpToRuneBoundary(t *testing.T) {
	if got, want := clip("héllo", 2), "h [+5 bytes]"; got != want {
		t.Errorf("clip = %q, want %q", got, want)
	}
	if got := clip("héllo", 6); got != "héllo" {
		t.Errorf("clip left a short string alone = %q", got)
	}
}

func clipAll(lines []string) []string {
	out := make([]string, len(lines))
	for i, line := range lines {
		out[i] = clip(line, 20)
	}
	return out
}

func TestClaudeOneBudgetAcrossProbeAndAccounts(t *testing.T) {
	r, _ := claudeFixture(t, "exit 99") // This test must not start a subprocess.
	r.payload.TimeoutSeconds = 1
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		var attempts []string
		_, err := r.claudeWithAttempt(t.Context(), func(ctx context.Context, _ claudeAccount, _, name, _ string, _ func(string) string) (claudeResult, error) {
			attempts = append(attempts, name)
			if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(started.Add(time.Second)) {
				t.Fatalf("%s deadline=%v, present=%t; want the original budget", name, deadline, ok)
			}
			switch name {
			case "probe":
				time.Sleep(300 * time.Millisecond)
				return claudeResult{}, nil
			case "work":
				time.Sleep(300 * time.Millisecond)
				quota := true
				return claudeResult{IsError: &quota, APIError: "usage_limit_reached"}, errors.New("quota")
			case "personal":
				select {
				case <-ctx.Done():
					return claudeResult{}, ctx.Err()
				case <-time.After(700 * time.Millisecond):
					return claudeResult{}, nil
				}
			default:
				t.Fatalf("unexpected attempt %q", name)
				return claudeResult{}, nil
			}
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("claude error=%v, want deadline", err)
		}
		if elapsed := time.Since(started); elapsed != time.Second {
			t.Fatalf("overall budget took %v, want 1s of virtual time", elapsed)
		}
		if !slices.Equal(attempts, []string{"probe", "work", "personal"}) {
			t.Fatalf("attempts=%v, want probe, work, personal", attempts)
		}
	})
}

func TestClaudeRejectsUnconfirmedQuotaAndErrorResults(t *testing.T) {
	for _, tc := range []struct {
		name, reply string
		exit        int
	}{
		{"capacity", `{"type":"result","is_error":true,"api_error_status":429,"result":"capacity"}`, 0},
		{"error_verdict", `{"type":"result","is_error":true,"result":"VERDICT: MERGE"}`, 0},
		{"incomplete", `{"type":"result","result":"missing error marker"}`, 0},
		{"abnormal_exit", `{"type":"result","is_error":false,"result":"VERDICT: MERGE"}`, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := claudeFixture(t, `input=$(cat)
if [ "$input" = 'Reply with exactly: OK' ]; then
 printf '%s' '{"type":"result","is_error":false,"result":"OK"}'; exit
fi
printf '%s' '`+tc.reply+`'
`+fmt.Sprintf("exit %d\n", tc.exit))
			if _, err := r.claude(t.Context()); err == nil {
				t.Fatal("error result accepted")
			}
			if _, err := os.Stat(filepath.Join(r.archive, "claude-personal.request.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("unexpected account retry", err)
			}
		})
	}
}

func TestClaudeLoginAndModelFallback(t *testing.T) {
	r, _ := claudeFixture(t, `
[ -z "${CLAUDE_CODE_OAUTH_TOKEN:-}" ] || exit 10
[ -z "${ANTHROPIC_API_KEY:-}" ] || exit 11
[ "${CLAUDE_CODE_DISABLE_BACKGROUND_TASKS:-}" = 1 ] || exit 13
input=$(cat)
if [ "$input" = 'Reply with exactly: OK' ]; then
 printf '%s' '{"type":"result","is_error":true,"api_error_status":404,"result":"model is unavailable"}'; exit 1
fi
case " $* " in *' --model fallback '*) ;; *) exit 12;; esac
printf '%s' '{"type":"result","is_error":false,"result":"login fallback succeeded"}'
`)
	r.cfg.ClaudeTokenDir = filepath.Join(t.TempDir(), "missing")
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("ANTHROPIC_API_KEY", "should-not-be-used")
	t.Setenv("CLAUDE_CODE_DISABLE_BACKGROUND_TASKS", "0")
	if err := os.Mkdir(filepath.Join(home, ".claude"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, ".claude", ".credentials.json"), []byte(`{"test":"CLI owns validation"}`), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := r.claude(t.Context())
	if err != nil || out != "login fallback succeeded" {
		t.Fatalf("login/model fallback = %q, %v", out, err)
	}
}
