package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// process runs a tool to completion and returns its bounded stdout.
func process(ctx context.Context, lock *os.File, dir, input string, env []string, name string, args ...string) (string, error) {
	var stdout limitedBuffer
	err := supervise(ctx, lock, dir, input, env, &stdout, name, args...)
	return stdout.String(), err
}

// supervise runs a tool in its own process group and delivers stdout to out
// as it arrives, in pipe-sized chunks that can split a line or a secret. A
// write error from out stops the tool. Writes to out happen on a background
// goroutine, and supervise returns only after the last of them returns, so
// the caller may read whatever out collected without further
// synchronization; a sink whose Write never returns holds supervise with it.
// Cancellation and normal exit both clean up descendants before releasing
// the worker's pod lock.
func supervise(ctx context.Context, lock *os.File, dir, input string, env []string, out io.Writer, name string, args ...string) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(runCtx, name, args...)
	cmd.Dir, cmd.Env, cmd.Stdin = dir, env, bytes.NewBufferString(input)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Keep the lock alive if this worker is killed before it can reap the
	// tool. A replacement must not overlap a surviving Claude process.
	if lock != nil {
		cmd.ExtraFiles = []*os.File{lock}
	}
	cmd.WaitDelay = 2 * time.Second
	var stderr limitedBuffer
	outReader, outWriter, err := os.Pipe()
	if err != nil {
		return err
	}
	defer outReader.Close()
	defer outWriter.Close()
	errReader, errWriter, err := os.Pipe()
	if err != nil {
		return err
	}
	defer errReader.Close()
	defer errWriter.Close()
	// Own these pipes so Wait observes the leader's exit immediately instead
	// of waiting for descendants to close inherited stdout/stderr handles.
	cmd.Stdout, cmd.Stderr = outWriter, errWriter
	cmd.Cancel = func() error {
		err := unix.Kill(-cmd.Process.Pid, unix.SIGKILL)
		if errors.Is(err, unix.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	copied := make(chan error, 2)
	drain := func(dst io.Writer, src *os.File) {
		_, err := io.Copy(dst, src)
		if err != nil {
			// A sink that refuses more output ends the tool rather than
			// leaving it blocked on a full pipe until its deadline.
			cancel()
		}
		copied <- err
	}
	go drain(out, outReader)
	go drain(&stderr, errReader)
	waitErr := cmd.Wait()
	cleanupErr := unix.Kill(-cmd.Process.Pid, unix.SIGKILL)
	if errors.Is(cleanupErr, unix.ESRCH) {
		cleanupErr = nil
	}
	closeErr := errors.Join(outWriter.Close(), errWriter.Close())
	// A tool that deliberately escaped its process group must not keep pipe
	// readers alive indefinitely. Ordinary descendants die with the group.
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	var copyErr error
	for range 2 {
		select {
		case err := <-copied:
			copyErr = errors.Join(copyErr, err)
		case <-timer.C:
			_ = outReader.Close()
			_ = errReader.Close()
			copyErr = errors.Join(copyErr, exec.ErrWaitDelay, <-copied)
		}
	}
	if errors.Is(copyErr, errOutputLimit) {
		return errors.Join(copyErr, cleanupErr)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err := errors.Join(cleanupErr, closeErr, copyErr); err != nil {
		return fmt.Errorf("clean up %s: %w", name, err)
	}
	if waitErr != nil {
		return fmt.Errorf("%s: %w: %s", name, waitErr, tail(stderr.String(), 4000))
	}
	return nil
}

const maxOutput = 8 << 20

// The bounds that stop a tool, maxOutput and maxStream, wrap errOutputLimit;
// a long line is truncated instead. errors.Is on it identifies an
// overflow, which supervise reports instead of the cancellation it causes.
var errOutputLimit = errors.New("tool output limit exceeded")

// limitedBuffer refuses output beyond maxOutput; supervise then stops the
// tool.
type limitedBuffer struct{ buffer bytes.Buffer }

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if b.buffer.Len()+len(p) > maxOutput {
		return 0, fmt.Errorf("%w: more than %d MiB", errOutputLimit, maxOutput>>20)
	}
	return b.buffer.Write(p)
}
func (b *limitedBuffer) String() string { return b.buffer.String() }

// lineWriter delivers each newline-terminated line to emit, empty or not,
// without its newline, so a secret split across pipe reads is redacted
// whole. A line beyond maxLine is cut there, with the rest of it dropped and
// truncated reported. The whole stream is bounded too: a Write that would take
// it past maxStream bytes is refused whole with an error wrapping
// errOutputLimit, which stops the tool. Flush delivers an unterminated final
// line; a tool that ends without a newline still yields its last line.
type lineWriter struct {
	emit     func(line string, truncated bool)
	pending  []byte
	dropping bool
	total    int
}

const maxLine = 1 << 20

// maxStream is larger than maxOutput, which bounds one buffered document (a
// tool's stdout or stderr), because a stream carries every event, tool
// results included.
const maxStream = 64 << 20

func (w *lineWriter) Write(p []byte) (int, error) {
	w.total += len(p)
	if w.total > maxStream {
		return 0, fmt.Errorf("%w: more than %d MiB", errOutputLimit, maxStream>>20)
	}
	rest := p
	for {
		end := bytes.IndexByte(rest, '\n')
		if end < 0 {
			w.take(rest)
			return len(p), nil
		}
		w.take(rest[:end])
		w.deliver()
		rest = rest[end+1:]
	}
}

// take appends chunk to the pending line, keeping it within maxLine.
func (w *lineWriter) take(chunk []byte) {
	if w.dropping {
		return
	}
	if room := maxLine - len(w.pending); len(chunk) > room {
		chunk, w.dropping = chunk[:room], true
	}
	w.pending = append(w.pending, chunk...)
}

func (w *lineWriter) Flush() {
	if len(w.pending) > 0 || w.dropping {
		w.deliver()
	}
}

func (w *lineWriter) deliver() {
	w.emit(string(w.pending), w.dropping)
	w.pending, w.dropping = w.pending[:0], false
}

func tail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}

func writeNew(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// Persist each directory in its parent before relying on files beneath it.
// Existing paths repeat the barrier in case a prior creation was interrupted.
func makeDurableDirs(path string) error {
	err := os.Mkdir(path, 0700)
	if errors.Is(err, os.ErrNotExist) {
		if err := makeDurableDirs(filepath.Dir(path)); err != nil {
			return err
		}
		err = os.Mkdir(path, 0700)
	}
	if errors.Is(err, os.ErrExist) {
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", path)
		}
		return syncDir(filepath.Dir(path))
	}
	if err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func acquireLock(path, ack string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			_ = acknowledge(ack, "busy")
		}
		return nil, fmt.Errorf("pod lock: %w", err)
	}
	// The pod preStop hook creates this before signalling workers. Check
	// under the lock so a queued launch cannot start during shutdown.
	if _, err := os.Stat(path + ".stopping"); !errors.Is(err, os.ErrNotExist) {
		_ = f.Close()
		if err != nil {
			return nil, err
		}
		_ = acknowledge(ack, "busy")
		return nil, fmt.Errorf("pod shutting down")
	}
	if err = acknowledge(ack, "accepted"); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}
func acknowledge(path, value string) error {
	if path == "" {
		return nil
	}
	if err := os.WriteFile(path+".tmp", []byte(value+"\n"), 0600); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

// Avoid propagating worker RPC credentials or API billing overrides to tools.
func toolEnv(token, gh string) []string {
	env := make([]string, 0, len(os.Environ())+2)
	for _, e := range os.Environ() {
		key, _, _ := strings.Cut(e, "=")
		switch key {
		case "KANEO_API_KEY", "DISPATCH_API_KEY", "KANEO_API_URL", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_BASE_URL", "CLAUDE_CODE_OAUTH_TOKEN", "GH_TOKEN":
			continue
		}
		env = append(env, e)
	}
	env = append(env, "GH_TOKEN="+gh)
	if token != "" {
		env = append(env, "CLAUDE_CODE_OAUTH_TOKEN="+token)
	}
	return env
}

var _ io.Writer = (*limitedBuffer)(nil)
