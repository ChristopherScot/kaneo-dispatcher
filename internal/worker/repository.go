package worker

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func (r *runner) ensureRepository(ctx context.Context) (resultErr error) {
	info, err := os.Lstat(r.dir)
	if err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("repository path is not a directory")
		}
		origin, err := r.git(ctx, "config", "--get", "remote.origin.url")
		if err != nil {
			return err
		}
		if !repositoryOriginMatches(origin, r.cfg.Repo) {
			return fmt.Errorf("existing checkout belongs to a different repository; preserved")
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmp, err := os.MkdirTemp(filepath.Dir(r.dir), ".kaneo-clone-")
	if err != nil {
		return err
	}
	defer func() {
		if err := os.RemoveAll(tmp); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("clean up repository clone: %w", err))
		}
	}()
	clone := filepath.Join(tmp, "repo")
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if _, err := process(ctx, r.lock, tmp, "", toolEnv("", r.ghToken), "git",
		"-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential",
		"clone", "--quiet", "--", "https://github.com/"+r.cfg.Repo+".git", clone); err != nil {
		return err
	}
	if _, err := os.Lstat(r.dir); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("repository path appeared during clone; preserved")
	}
	return os.Rename(clone, r.dir)
}

func repositoryOriginMatches(origin, repo string) bool {
	for _, prefix := range []string{"https://github.com/", "git@github.com:", "ssh://git@github.com/"} {
		if slug, ok := strings.CutPrefix(origin, prefix); ok {
			return strings.EqualFold(strings.TrimSuffix(slug, ".git"), repo)
		}
	}
	return false
}

// removeTestCheckouts operates only on the worker's reserved scratch tree.
// A local Go module cache can contain read-only directories. Repair directory
// permissions only on that failure path, without following links outside it.
func removeTestCheckouts(path string) error {
	removeErr := os.RemoveAll(path)
	if !errors.Is(removeErr, fs.ErrPermission) {
		return removeErr
	}
	// OpenRoot follows the final symlink. Only repair the actual directory
	// whose removal failed, even if its name was replaced before open.
	original, err := os.Lstat(path)
	if err != nil || !original.IsDir() {
		return removeErr
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	defer root.Close()
	opened, err := root.Stat(".")
	if err != nil || !os.SameFile(original, opened) {
		return removeErr
	}
	err = fs.WalkDir(root.FS(), ".", func(name string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return root.Chmod(name, 0700)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return os.RemoveAll(path)
}
