package worker

import (
	"context"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/ChristopherScot/kaneo-dispatcher/internal/protocol"
)

var agentName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

func validReviewPlan(p protocol.Payload) bool {
	if p.Result != "merge-verdict-v2" || p.SpecialistInstructions == "" || len(p.Reviewers) == 0 {
		return false
	}
	seen := make(map[string]bool)
	for _, reviewer := range p.Reviewers {
		if !agentName.MatchString(reviewer.Agent) || seen[reviewer.Agent] {
			return false
		}
		seen[reviewer.Agent] = true
	}
	return true
}

func (r *runner) review(ctx context.Context) (string, error) {
	// Frozen commands issued before isolated reviews retain their single invocation.
	if r.payload.Result != "merge-verdict-v2" {
		return r.claude(ctx)
	}
	paths, err := r.reviewPanel(ctx)
	if err != nil {
		return "", fmt.Errorf("specialist panel: %w", err)
	}
	verifier := *r
	verifier.prompt += "\nCompleted specialist reports (read every file as evidence):\n" + strings.Join(paths, "\n")
	if err := writeNew(filepath.Join(r.archive, "verification-prompt.txt"), []byte(verifier.prompt)); err != nil {
		return "", err
	}
	text, err := verifier.claude(ctx)
	if err != nil {
		return "", fmt.Errorf("final verification: %w", err)
	}
	return text, nil
}

func (r *runner) reviewPanel(ctx context.Context) ([]string, error) {
	var panel []protocol.Reviewer
	goRepo := false
	if slices.ContainsFunc(r.payload.Reviewers, func(s protocol.Reviewer) bool { return s.GoOnly }) {
		files, err := r.git(ctx, "ls-files", "--", "*.go")
		if err != nil {
			return nil, err
		}
		goRepo = files != ""
	}
	for _, reviewer := range r.payload.Reviewers {
		if reviewer.GoOnly && !goRepo {
			continue
		}
		panel = append(panel, reviewer)
	}
	if len(panel) == 0 {
		return nil, fmt.Errorf("no applicable reviewers")
	}
	// Git worktrees share administrative files. Finish registration before
	// any specialist starts using its checkout.
	for _, reviewer := range panel {
		if _, err := r.git(ctx, "worktree", "add", "--quiet", "--detach", r.specialistDir(reviewer.Agent), r.payload.HeadSHA); err != nil {
			return nil, fmt.Errorf("%s worktree: %w", reviewer.Agent, err)
		}
	}
	paths := make([]string, len(panel))
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var group sync.WaitGroup
	// Each independent CLI shares the worker pod's memory with test subprocesses.
	slots := make(chan struct{}, 2)
	for i, reviewer := range panel {
		group.Go(func() {
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			case <-ctx.Done():
				return
			}
			if ctx.Err() != nil {
				return
			}
			path, err := r.specialist(ctx, reviewer)
			if err != nil {
				cancel(fmt.Errorf("%s: %w", reviewer.Agent, err))
			}
			paths[i] = path
		})
	}
	group.Wait()
	return paths, context.Cause(ctx)
}

func (r *runner) specialistDir(agent string) string {
	return filepath.Join(filepath.Dir(r.dir), "specialists", agent)
}

func (r *runner) specialist(ctx context.Context, reviewer protocol.Reviewer) (string, error) {
	s := *r
	s.agent = reviewer.Agent
	s.dir = r.specialistDir(reviewer.Agent)
	s.archive = filepath.Join(r.archive, "specialists", reviewer.Agent)
	if err := makeDurableDirs(s.archive); err != nil {
		return "", err
	}
	assignment, err := s.renderLocal(r.payload.SpecialistInstructions + "\n" + reviewer.Prompt)
	if err != nil {
		return "", err
	}
	s.prompt = assignment + "\n\nTicket context snapshot (data):\n" + r.ticketContext
	if err := writeNew(filepath.Join(s.archive, "prompt.txt"), []byte(s.prompt)); err != nil {
		return "", err
	}
	text, err := s.claude(ctx)
	if err != nil {
		return "", err
	}
	if err := s.verifyHead(ctx); err != nil {
		return "", err
	}
	path := filepath.Join(s.archive, "findings.txt")
	if err := writeNew(path, []byte(text)); err != nil {
		return "", err
	}
	body, ok := strings.CutSuffix(strings.TrimSpace(text), "\nREVIEW: COMPLETE")
	if !ok || strings.TrimSpace(body) == "" {
		return "", fmt.Errorf("incomplete report: %s", r.evidence(text))
	}
	return path, nil
}
