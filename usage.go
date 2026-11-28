package main

// The work account's Claude usage, read through a session pod.

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"
)

// usageProbe is the shell the usage exec runs. See usage.sh.
//
//go:embed usage.sh
var usageProbe string

// streamExec runs argv in a pod with its output streamed to stdout and
// stderr, and reports the exit code. As with execer, an error means the
// command could not be run at all.
type streamExec func(ctx context.Context, pod string, argv []string, stdout, stderr io.Writer) (int, error)

// usageReader reports the work account's usage as seen from one pod.
type usageReader func(ctx context.Context, pod string) (claudeUsage, error)

// usageWindow is one rolling limit. Utilization is the share used, 0-1.
type usageWindow struct {
	Utilization float64 `json:"utilization"`
	ResetsAt    int64   `json:"resetsAt"`
}

// claudeUsage is the two windows a promotion is gated on.
type claudeUsage struct {
	FiveHour usageWindow
	SevenDay usageWindow
}

// allows is true when both windows have more than minRemaining left. The
// comparison is in whole basis points, so a reading exactly at the limit is
// decided the same way whatever the threshold, not by float rounding.
func (u claudeUsage) allows(minRemaining float64) bool {
	limit := basisPoints(1 - minRemaining)
	return basisPoints(u.FiveHour.Utilization) < limit && basisPoints(u.SevenDay.Utilization) < limit
}

func basisPoints(share float64) int64 { return int64(math.Round(share * 10000)) }

// parseUsage reads Claude Code's rate_limit_event line. A missing window is
// an error, never zero usage: the promotion gate must fail closed.
func parseUsage(line []byte) (claudeUsage, error) {
	var event struct {
		Type string `json:"type"`
		Info struct {
			Windows struct {
				FiveHour *usageWindow `json:"five_hour"`
				SevenDay *usageWindow `json:"seven_day"`
			} `json:"unifiedWindows"`
		} `json:"rate_limit_info"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(line), &event); err != nil {
		return claudeUsage{}, fmt.Errorf("usage report: %w", err)
	}
	if event.Type != "rate_limit_event" {
		return claudeUsage{}, fmt.Errorf("usage report is a %q event", event.Type)
	}
	w := event.Info.Windows
	if w.FiveHour == nil || w.SevenDay == nil {
		return claudeUsage{}, errors.New("usage report is missing the five_hour or seven_day window")
	}
	// A share outside 0-1 most likely means the CLI changed units; failing
	// loudly beats holding every day for a reason nobody sees.
	for _, u := range []float64{w.FiveHour.Utilization, w.SevenDay.Utilization} {
		if u < 0 || u > 1 {
			return claudeUsage{}, fmt.Errorf("usage report has utilization %v, want a share from 0 to 1", u)
		}
	}
	return claudeUsage{FiveHour: *w.FiveHour, SevenDay: *w.SevenDay}, nil
}

// maxUsageOutput bounds what the probe may write back: one JSON line.
const maxUsageOutput = 64 << 10

// readUsage runs the probe in pod through run and parses its output.
func readUsage(ctx context.Context, pod string, run streamExec) (claudeUsage, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	var out bytes.Buffer
	diagnostics := &keepFirst{n: maxProbeDiagnostics}
	rc, err := run(ctx, pod, []string{"sh", "-c", usageProbe}, &limitedWriter{w: &out, n: maxUsageOutput}, diagnostics)
	if err != nil {
		return claudeUsage{}, fmt.Errorf("usage probe in %s: %w", pod, err)
	}
	if rc != 0 {
		return claudeUsage{}, fmt.Errorf("usage probe in %s exited %d: %q", pod, rc, strings.TrimSpace(diagnostics.buf.String()))
	}
	return parseUsage(out.Bytes())
}

// maxProbeDiagnostics bounds how much of the probe's stderr a failure
// carries into the log.
const maxProbeDiagnostics = 2 << 10

// keepFirst keeps the first n bytes written and quietly drops the rest: for
// diagnostics, where a long message must not fail the command it describes.
type keepFirst struct {
	buf bytes.Buffer
	n   int
}

func (k *keepFirst) Write(p []byte) (int, error) {
	if room := k.n - k.buf.Len(); room > 0 {
		_, _ = k.buf.Write(p[:min(len(p), room)]) // bytes.Buffer.Write never returns an error
	}
	return len(p), nil
}

// limitedWriter accepts writes until they would pass n bytes in total, then
// fails that write, so a runaway probe ends the exec instead of growing the
// dispatcher's memory.
type limitedWriter struct {
	w io.Writer
	n int
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	if len(p) > l.n {
		return 0, errors.New("output over limit")
	}
	l.n -= len(p)
	return l.w.Write(p)
}
