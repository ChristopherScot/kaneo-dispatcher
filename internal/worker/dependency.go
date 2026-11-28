package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/ChristopherScot/kaneo-dispatcher/internal/protocol"
	"golang.org/x/sys/unix"
)

// Only the current command's archive can supply a dependency report. The
// caller has already verified the checkout or published the author's work.
func (r *runner) reportDependency(ctx context.Context) (bool, error) {
	if r.payload.DependencyInstructions == "" {
		return false, nil
	}
	f, err := os.OpenFile(filepath.Join(r.archive, "dependency.json"), os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return true, r.block(ctx, "Could not read the worker dependency result: "+r.redact(err.Error()))
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return true, r.block(ctx, "The worker dependency result must be a regular file.")
	}
	raw, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil {
		return true, r.block(ctx, "Could not read the worker dependency result: "+r.redact(err.Error()))
	}
	var dep protocol.Dependency
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if len(raw) > 4096 || dec.Decode(&dep) != nil || dec.Decode(new(any)) != io.EOF || !dep.Valid() {
		return true, r.block(ctx, "The worker produced an invalid dependency report. Its command archive contains the original result.")
	}
	dep.Reason = strings.TrimSpace(r.redact(dep.Reason))
	return true, r.report(ctx, protocol.Report{Event: r.cfg.Stage + "-dependency", Dependency: &dep})
}
