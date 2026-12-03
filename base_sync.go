package main

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
)

// Carried across the author, test and review visits in one automatic repair chain.
type baseSync struct {
	PR       int    `json:"pr"`
	Head     string `json:"head"`
	Attempts int    `json:"attempts"`
}

type staleBase struct {
	pr         int
	base, head string
}

func (s *staleBase) Error() string {
	return fmt.Sprintf("PR #%d at %s does not contain the default-branch revision %s", s.pr, s.head, s.base)
}

func (d *dispatcher) checkBase(ctx context.Context, repo string, pr int, base, head string) error {
	if base == head {
		return nil
	}
	var comparison struct {
		Behind *int `json:"behind_by"`
	}
	if err := d.github(ctx, "/repos/"+repo+"/compare/"+base+"..."+head+"?per_page=1", &comparison); err != nil {
		return err
	}
	if comparison.Behind == nil || *comparison.Behind < 0 {
		return fmt.Errorf("missing or invalid behind_by in branch comparison")
	}
	if *comparison.Behind > 0 {
		return &staleBase{pr: pr, base: base, head: head}
	}
	return nil
}

// Return a refusal even after a successful transition: the caller requested
// permission to start checking or merge this head, and must stop.
func (d *projectDispatcher) redirectBase(ctx context.Context, cm *corev1.ConfigMap, command *workerCommand, task string, stale *staleBase) error {
	_, generation := d.kaneoLimit.state()
	event := "base-sync-needed"
	attempts := 1
	if command.BaseSync != nil && command.BaseSync.PR == stale.pr {
		attempts += command.BaseSync.Attempts
	}
	reason := stale.Error() + ". Returning the existing PR to the author for a base update. Its new head must pass testing and review."
	switch {
	case command.Change != nil:
		event = "base-sync-held"
		reason = stale.Error() + ". Updating this signed revision requires a new operator decision."
	case attempts > 2:
		event = "base-sync-held"
		reason = stale.Error() + ". Two automatic base updates have already been requested. Inspect continuing base drift before retrying."
	}
	if err := d.verificationNote(ctx, task, reason+" (command "+command.ID+")", false); err != nil {
		return err
	}
	var repaired *baseSync
	if event == "base-sync-needed" {
		repaired = &baseSync{PR: stale.pr, Head: stale.head, Attempts: attempts}
	}
	if err := d.transitionReport(ctx, cm, command, workerReport{Task: task, Command: command.ID, Event: event}, "redirect", generation, repaired); err != nil {
		return err
	}
	return blocked("%s", reason)
}
