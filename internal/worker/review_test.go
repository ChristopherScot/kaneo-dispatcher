package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ChristopherScot/kaneo-dispatcher/internal/protocol"
)

// The fake CLI makes conflicting edits to the same tracked file. A verifier
// must see the pinned original and both reports, or never run on a partial panel.
func TestIsolatedMergeReview(t *testing.T) {
	for _, scenario := range []string{"complete", "incomplete", "changed revision", "verification timeout"} {
		t.Run(scenario, func(t *testing.T) {
			r, _ := claudeFixture(t, `
input=$(cat)
if [ "$input" = "Reply with exactly: OK" ]; then printf '%s' '{"type":"result","is_error":false,"result":"OK"}'; exit; fi
agent=""
while [ "$#" -gt 0 ]; do
 if [ "$1" = "--agent" ]; then agent=$2; break; fi
 shift
done
if [ -n "$agent" ]; then
 test . -ef "$COMMAND/specialists/$agent"
 test "$(git rev-parse HEAD)" = "$REVIEW_HEAD"
 test "$(cat source.go)" = original
 echo "$agent" > source.go
 if [ "$SCENARIO" = "changed revision" ] && [ "$agent" = first ]; then
 git -c user.name=Test -c user.email=test@example.invalid -c commit.gpgsign=false commit -qam changed
 fi
 if [ "$SCENARIO" = incomplete ] && [ "$agent" = second ]; then
 printf '%s' '{"type":"result","is_error":false,"result":"Missing reference.\nREVIEW: BLOCKED"}'
 else
 printf '{"type":"result","is_error":false,"result":"%s checked.\\nREVIEW: COMPLETE"}' "$agent"
 fi
else
 touch "$COMMAND/verified"
 test "$(cat source.go)" = original
 for agent in first second; do
 file="$ARCHIVE/specialists/$agent/findings.txt"
 echo "$input" | grep -Fq "$file"
 grep -Fq "$agent checked." "$file"
 done
 if [ "$SCENARIO" = "verification timeout" ]; then exec sleep 120; fi
 printf '%s' '{"type":"result","is_error":false,"result":"Evidence checked.\nVERDICT: MERGE"}'
fi`)
			root := t.TempDir()
			r.dir = filepath.Join(root, "checkout")
			if err := os.Mkdir(r.dir, 0700); err != nil {
				t.Fatal(err)
			}
			git := func(args ...string) string {
				t.Helper()
				o, err := r.git(t.Context(), args...)
				if err != nil {
					t.Fatal(err)
				}
				return o
			}
			git("init", "-q")
			if err := os.WriteFile(filepath.Join(r.dir, "source.go"), []byte("original\n"), 0600); err != nil {
				t.Fatal(err)
			}
			git("add", "source.go")
			git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false", "commit", "-qm", "seed")
			head := git("rev-parse", "HEAD")
			r.payload = protocol.Payload{Result: "merge-verdict-v2", HeadSHA: head, BaseSHA: head, TimeoutSeconds: 90, VerificationSeconds: 30, Reviewers: []protocol.Reviewer{{Agent: "first"}, {Agent: "second", GoOnly: true}}}
			if scenario == "verification timeout" {
				r.payload.VerificationSeconds = 1
			}
			t.Setenv("SCENARIO", scenario)
			t.Setenv("COMMAND", root)
			t.Setenv("ARCHIVE", r.archive)
			t.Setenv("REVIEW_HEAD", head)
			result, err := r.review(t.Context())
			switch scenario {
			case "complete":
				if err != nil || !strings.HasSuffix(result, "VERDICT: MERGE") {
					t.Fatalf("verification = %q, %v", result, err)
				}
			case "incomplete":
				if err == nil || !strings.Contains(err.Error(), "Missing reference") {
					t.Fatalf("expected blocked specialist: %v", err)
				}
				if _, err := os.Stat(filepath.Join(root, "verified")); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("incomplete panel reached verifier")
				}
			case "changed revision":
				if err == nil || !strings.Contains(err.Error(), "worker checkout changed") {
					t.Fatalf("expected rejected revision, got %v", err)
				}
				if _, err := os.Stat(filepath.Join(root, "verified")); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("changed revision reached verifier")
				}
			case "verification timeout":
				if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "final verification") {
					t.Fatalf("expected verification deadline: %v", err)
				}
			}
		})
	}
}
