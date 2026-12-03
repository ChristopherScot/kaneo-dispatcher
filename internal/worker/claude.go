package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

type claudeAccount struct{ name, token string }
type claudeResult struct {
	Type      string  `json:"type"`
	IsError   *bool   `json:"is_error"`
	Result    *string `json:"result"`
	Subtype   string  `json:"subtype"`
	APIError  string  `json:"api_error"`
	APIStatus int     `json:"api_error_status"`
}

// decodeClaude parses the final stream-json line. Only a complete result
// event counts; any earlier event, or none at all, is an incomplete run.
func decodeClaude(raw string) (claudeResult, error) {
	var result claudeResult
	if raw == "" {
		return result, fmt.Errorf("no Claude result")
	}
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		return result, fmt.Errorf("invalid Claude result: %w", err)
	}
	if result.Type != "result" || result.IsError == nil || result.Result == nil {
		return result, fmt.Errorf("incomplete Claude result")
	}
	return result, nil
}

func (result claudeResult) quota() bool {
	if result.IsError == nil || !*result.IsError {
		return false
	}
	switch result.APIError {
	case "usage_limit_reached", "model_requires_usage_credits", "long_context_credits_required":
		return true
	}
	return false
}
func (result claudeResult) unavailableModel() bool {
	if result.IsError == nil || !*result.IsError {
		return false
	}
	text := ""
	if result.Result != nil {
		text = strings.ToLower(*result.Result)
	}
	return result.APIStatus == 404 || strings.Contains(text, "not support this model") || strings.Contains(text, "model is unavailable")
}

func (r *runner) claudeAccounts() ([]claudeAccount, error) {
	var accounts []claudeAccount
	for _, account := range []struct{ name, file string }{{"work", "oauth-token"}, {"personal", "oauth-token-personal"}} {
		raw, err := os.ReadFile(filepath.Join(r.cfg.ClaudeTokenDir, account.file))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read %s Claude credential: %w", account.name, err)
		}
		if token := strings.TrimSpace(string(raw)); token != "" {
			accounts = append(accounts, claudeAccount{account.name, token})
		}
	}
	if len(accounts) > 0 {
		return accounts, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(filepath.Join(home, ".claude", ".credentials.json"))
	if err != nil || info.Size() == 0 {
		return nil, fmt.Errorf("no mounted Claude credentials or CLI login")
	}
	return []claudeAccount{{name: "login"}}, nil
}

// claude runs the frozen prompt through the real Claude subprocess.
func (r *runner) claude(ctx context.Context) (string, error) {
	return r.claudeWithAttempt(ctx, r.claudeAttempt)
}

// A claudeAttempter runs one Claude invocation of input under ctx's deadline.
// attempt names the archive files and log lines ("probe" or the account
// name). The result is returned even alongside an error so the caller can
// judge quota() and unavailableModel(); once ctx is done the error wraps
// ctx.Err(). redact strips credentials from any text the attempt records.
type claudeAttempter func(ctx context.Context, account claudeAccount, model, attempt, input string, redact func(string) string) (claudeResult, error)

// claudeWithAttempt owns one budget covering the probe and every account
// attempt. Every retry receives the same immutable prompt; only confirmed
// account quota permits a replay. Orchestration is separate from subprocess
// execution so budget tests can advance a fake clock without depending on
// shell startup or archive fsync latency.
func (r *runner) claudeWithAttempt(ctx context.Context, run claudeAttempter) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(r.payload.TimeoutSeconds)*time.Second)
	defer cancel()
	accounts, err := r.claudeAccounts()
	if err != nil {
		return "", err
	}
	redactionAccounts := slices.Clone(accounts)
	slices.SortFunc(redactionAccounts, func(a, b claudeAccount) int { return len(b.token) - len(a.token) })
	redact := func(s string) string {
		s = r.redact(s)
		for _, account := range redactionAccounts {
			if account.token != "" {
				s = strings.ReplaceAll(s, account.token, "[redacted]")
			}
		}
		return oauthSecret.ReplaceAllString(s, "[redacted]")
	}
	model := r.cfg.Model
	// Each failed attempt is logged here with its structured identity. The
	// command-level failure, if the attempt turns out to be the last, is a
	// separate event that Run logs.
	attemptFailed := func(attempt string, account claudeAccount, model string, result claudeResult, err error) {
		r.log.Warn("Claude attempt failed", "attempt", attempt, "account", account.name, "model", model, "api_error", result.APIError, "api_error_status", result.APIStatus, "error", redact(err.Error()))
	}
	probeCtx, probeCancel := context.WithTimeout(ctx, 120*time.Second)
	probe, err := run(probeCtx, accounts[0], model, "probe", "Reply with exactly: OK", redact)
	probeCancel()
	if err != nil {
		attemptFailed("probe", accounts[0], model, probe, err)
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return "", err
		}
		switch {
		case (probe.quota() || probe.unavailableModel()) && r.cfg.Fallback != "" && r.cfg.Fallback != model:
			model = r.cfg.Fallback
			r.log.Warn("Claude model unavailable for this account; using fallback", "model", model)
		case probe.quota() && len(accounts) > 1:
			accounts = accounts[1:]
			r.log.Warn("Claude probe confirmed work account quota; using personal account", "account", accounts[0].name)
		default:
			return "", err
		}
	}
	for i, account := range accounts {
		result, err := run(ctx, account, model, account.name, r.prompt, redact)
		text := ""
		if result.Result != nil {
			text = redact(*result.Result)
		}
		if err == nil {
			return text, nil
		}
		attemptFailed(account.name, account, model, result, err)
		if ctx.Err() != nil {
			return text, err
		}
		if !result.quota() || i+1 == len(accounts) {
			return text, err
		}
		// Preserve failed-attempt evidence without allowing it to become
		// the next account's terminal result.
		for _, name := range []string{"dependency.json", "verdict.txt"} {
			from := filepath.Join(r.archive, name)
			if err := os.Rename(from, filepath.Join(r.archive, account.name+"-"+name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return "", fmt.Errorf("archive failed attempt result: %w", err)
			}
		}
		r.log.Warn("Claude account quota exhausted; retrying frozen prompt on next account", "account", accounts[i+1].name)
	}
	return "", fmt.Errorf("no Claude account attempted")
}

var oauthSecret = regexp.MustCompile(`sk-ant-[A-Za-z0-9_-]+`)

// claudeAttempt streams Claude's stream-json events to the log as they
// arrive and judges the run only by its final result event. The archived
// record keeps that final line: the full stream is already in the log.
func (r *runner) claudeAttempt(ctx context.Context, account claudeAccount, model, attempt, input string, redact func(string) string) (claudeResult, error) {
	prefix := filepath.Join(r.archive, "claude-"+attempt)
	metadata, err := json.Marshal(struct {
		Account, Model string
		StartedAt      time.Time
	}{account.name, model, time.Now().UTC()})
	if err != nil {
		return claudeResult{}, err
	}
	if err = writeNew(prefix+".request.json", metadata); err != nil {
		return claudeResult{}, err
	}
	logger := r.log.With("attempt", attempt, "account", account.name, "model", model)
	logger.Info("Claude attempt started")
	// stream-json emits one event per line and ends with the same result
	// object the json format prints; --verbose is what print mode requires
	// to stream.
	args := []string{"-p", "--output-format", "stream-json", "--verbose", "--model", model, "--permission-mode", "acceptEdits", "--settings", r.cfg.Settings, "--add-dir", r.dir, "--add-dir", r.archive}
	if r.agent != "" && attempt != "probe" {
		args = append(args, "--agent", r.agent)
	}
	if r.payload.Result == "merge-verdict-v2" {
		args = append(args, "--disallowedTools", "Agent", "Task")
	}
	// Headless Claude waits for background jobs even after its final answer.
	// Keep commanded work in the foreground: tool timeouts must stop the tool,
	// not silently start a background build that outlives the stage's verdict.
	env := toolEnv(account.token, r.ghToken)
	env = append(env, "CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1")
	// Errors are not logged here: claudeWithAttempt logs each failed attempt
	// once. The identity also travels in the error text, which is what a
	// dispatcher note shows a human.
	var last string
	var lastTruncated bool
	lines := &lineWriter{emit: func(line string, truncated bool) {
		if strings.TrimSpace(line) == "" {
			return
		}
		last, lastTruncated = line, truncated
		if truncated {
			logger.Warn("Claude output line truncated", "limit_bytes", maxLine, "text", clip(redact(line), 500))
			return
		}
		logClaudeEvent(logger, redact(line))
	}}
	processErr := supervise(ctx, r.lock, r.dir, input, env, lines, "claude", args...)
	lines.Flush()
	errorText := ""
	if processErr != nil {
		errorText = redact(processErr.Error())
	}
	output, err := json.Marshal(struct{ Output, Error string }{redact(last), errorText})
	if err != nil {
		return claudeResult{}, err
	}
	if err = writeNew(prefix+".result.json", output); err != nil {
		return claudeResult{}, err
	}
	result, decodeErr := decodeClaude(last)
	if decodeErr != nil {
		result = claudeResult{}
	}
	identity := fmt.Sprintf("Claude %s attempt (account %s, model %s)", attempt, account.name, model)
	if ctx.Err() != nil {
		return result, fmt.Errorf("%s: %w", identity, ctx.Err())
	}
	if processErr != nil {
		// A signal, output overflow, or failed cleanup is not a quota retry, even
		// if a partial result happened to contain an earlier quota response.
		var exit *exec.ExitError
		if !errors.As(processErr, &exit) || exit.ExitCode() < 0 {
			result = claudeResult{}
		}
		return result, fmt.Errorf("%s: %s", identity, errorText)
	}
	if lastTruncated {
		return claudeResult{}, fmt.Errorf("%s: final output line exceeded the %d-byte line limit", identity, maxLine)
	}
	if decodeErr != nil {
		return claudeResult{}, fmt.Errorf("%s: %w", identity, decodeErr)
	}
	if *result.IsError || (result.Subtype != "" && result.Subtype != "success") {
		return result, fmt.Errorf("%s reported failure: %s", identity, redact(*result.Result))
	}
	return result, nil
}

// logClaudeEvent condenses one redacted stream-json line into a log entry.
// Full tool inputs and results stay out of the log; the clipped previews are
// enough to follow progress. A line, message content, or content block whose
// shape is not recognized is still logged, so a schema change shows up
// rather than silencing the log.
func logClaudeEvent(logger *slog.Logger, line string) {
	// The result fields are the ones decodeClaude judges; only this
	// function's descriptive extras are declared here.
	var event struct {
		claudeResult
		Model      string   `json:"model"`
		SessionID  string   `json:"session_id"`
		DurationMS int      `json:"duration_ms"`
		NumTurns   int      `json:"num_turns"`
		CostUSD    *float64 `json:"total_cost_usd"`
		Message    struct {
			Content json.RawMessage `json:"content"`
		} `json:"message"`
	}
	if err := json.Unmarshal([]byte(line), &event); err != nil || event.Type == "" {
		logger.Info("Claude output", "text", clip(line, 2000))
		return
	}
	switch event.Type {
	case "system":
		logger.Info("Claude session", "subtype", event.Subtype, "session", event.SessionID, "session_model", event.Model)
	case "assistant", "user":
		blocks := contentBlocks(event.Message.Content)
		if len(blocks) == 0 {
			logger.Info("Claude output", "text", clip(line, 2000))
		}
		for _, block := range blocks {
			switch block.Type {
			case "text":
				logger.Info("Claude text", "text", clip(block.Text, 2000))
			case "tool_use":
				logger.Info("Claude tool call", "tool", block.Name, "input", clip(string(block.Input), 1000))
			case "tool_result":
				var text strings.Builder
				for _, inner := range contentBlocks(block.Content) {
					text.WriteString(inner.Text)
				}
				preview := text.String()
				if preview == "" {
					// Content of an unrecognized shape is shown raw rather than
					// as a plausible empty result.
					preview = string(block.Content)
				}
				logger.Info("Claude tool result", "is_error", block.IsError, "bytes", len(preview), "preview", clip(preview, 500))
			default:
				logger.Info("Claude content", "block_type", block.Type)
			}
		}
	case "result":
		attrs := []any{"subtype", event.Subtype, "turns", event.NumTurns, "duration_ms", event.DurationMS}
		if event.IsError != nil {
			attrs = append(attrs, "is_error", *event.IsError)
		}
		if event.CostUSD != nil {
			attrs = append(attrs, "cost_usd", *event.CostUSD)
		}
		logger.Info("Claude result", attrs...)
	default:
		logger.Info("Claude event", "type", event.Type, "subtype", event.Subtype)
	}
}

type contentBlock struct {
	Type    string          `json:"type"`
	Name    string          `json:"name"`
	Text    string          `json:"text"`
	Input   json.RawMessage `json:"input"`
	Content json.RawMessage `json:"content"`
	IsError bool            `json:"is_error"`
}

// contentBlocks accepts the two shapes message content takes: a plain string
// or a list of typed blocks. Any other shape yields no blocks, and callers
// fall back to the raw content so a schema change shows up rather than
// silencing the log.
func contentBlocks(raw json.RawMessage) []contentBlock {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return []contentBlock{{Type: "text", Text: text}}
	}
	var blocks []contentBlock
	if json.Unmarshal(raw, &blocks) != nil {
		return nil
	}
	return blocks
}

// clip keeps at most n bytes of s, backing up to a rune boundary, and notes
// how many bytes were cut.
func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + fmt.Sprintf(" [+%d bytes]", len(s)-n)
}
