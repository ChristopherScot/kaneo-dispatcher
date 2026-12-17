package main

// The one branch a task's work lives on, recorded once and kept.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// branchMap records one branch name per raw task ID. It is written once,
// while the first command for a task is being snapshotted, and never
// changed: the frozen prompts, the PR lookups and every later command read
// the same name, so an edited title or project key cannot move the work to
// a second branch. A command that fails to issue after the snapshot leaves
// the record for its retry. It is its own ConfigMap because every
// dispatcher version reads the command store as commands (see promotionMap).
const branchMap = "kaneo-branches"

// readBranch is the recorded branch for id, or "" if none is recorded.
func readBranch(cm *corev1.ConfigMap, id string) (string, error) {
	raw := cm.Data[id]
	if raw == "" {
		return "", nil
	}
	var branch string
	if err := json.Unmarshal([]byte(raw), &branch); err != nil {
		return "", fmt.Errorf("%s/%s: %w", branchMap, id, err)
	}
	if branch == "" {
		return "", fmt.Errorf("%s/%s: empty branch record", branchMap, id)
	}
	return branch, nil
}

// recordedBranch is readBranch against the live map.
func (d *dispatcher) recordedBranch(ctx context.Context, id string) (string, error) {
	cm, err := loadStateMap(ctx, d.stateMaps, branchMap)
	if err != nil {
		return "", err
	}
	return readBranch(cm, id)
}

// taskBranch is the branch a task's PRs are looked up on: the recorded one,
// or fix/<task-id>, the legacy name every card used before branches were
// recorded, so a task recorded by nothing still reads as the branch it has.
func (d *dispatcher) taskBranch(ctx context.Context, id string) (string, error) {
	branch, err := d.recordedBranch(ctx, id)
	if err != nil || branch != "" {
		return branch, err
	}
	return d.legacyBranch(id), nil
}

// legacyBranch is fix/<task-id>: the name every task had before branches
// were recorded, and the one name no other task can hold.
func (d *dispatcher) legacyBranch(id string) string {
	return d.branchPrefix + id
}

// assignBranch is the branch the next command for a task works on. The
// first call for a task decides it and records it; every later call reads
// the record. The decision keeps the legacy name while GitHub holds a branch
// or a PR under it, so an upgrade cannot orphan unfinished work, and
// otherwise names the branch after the ticket a human reads. A ticket ID is
// not unique over time (a project key can be changed or reused, and a new
// project numbers from 1 again), so a readable name GitHub already holds,
// or that recordBranch finds recorded for another task, is someone else's
// work; the task then keeps the legacy name, which only it can own.
func (d *projectDispatcher) assignBranch(ctx context.Context, repo, id string, number int, title string) (string, error) {
	branch, err := d.recordedBranch(ctx, id)
	if err != nil || branch != "" {
		return branch, err
	}
	legacy := d.legacyBranch(id)
	established, err := d.branchEstablished(ctx, repo, legacy)
	if err != nil {
		return "", err
	}
	if established {
		return d.recordBranch(ctx, id, legacy)
	}
	ticket, err := d.ticketID(ctx, number)
	if err != nil {
		return "", err
	}
	if ticket == "" {
		return d.recordBranch(ctx, id, legacy)
	}
	branch = d.branchPrefix + ticket
	if slug := branchSlug(title); slug != "" {
		branch += "-" + slug
	}
	taken, err := d.branchEstablished(ctx, repo, branch)
	if err != nil {
		return "", err
	}
	if taken {
		branch = legacy
	}
	return d.recordBranch(ctx, id, branch)
}

// branchEstablished is whether GitHub holds branch or any PR from it.
func (d *dispatcher) branchEstablished(ctx context.Context, repo, branch string) (bool, error) {
	sha, err := d.branchSHA(ctx, repo, branch)
	if err != nil || sha != "" {
		return sha != "", err
	}
	pr, err := d.pullRequestOn(ctx, repo, branch)
	return pr != nil, err
}

// recordBranch records a name for id unless a record already exists, and
// returns whichever name is recorded afterwards: of two replicas issuing
// the first command at once, the second reads the first's choice. The name
// is branch, or id's legacy name when branch is already recorded for
// another task, whose work may not be on GitHub yet.
func (d *dispatcher) recordBranch(ctx context.Context, id, branch string) (string, error) {
	var recorded string
	err := updateStateMap(ctx, d.stateMaps, branchMap, func(cm *corev1.ConfigMap) (stateWrite, error) {
		existing, err := readBranch(cm, id)
		if err != nil || existing != "" {
			recorded = existing
			return stateWrite{}, err
		}
		recorded = branch
		// An unreadable record for another task fails that task's own
		// reads; it is skipped here rather than blocking every new task.
		for key := range cm.Data {
			if other, err := readBranch(cm, key); err == nil && other == branch {
				recorded = d.legacyBranch(id)
				break
			}
		}
		return stateWrite{id, recorded}, nil
	})
	if err != nil {
		return "", err
	}
	return recorded, nil
}

// projectKey is the shape of a project key that can name a branch. Kaneo
// calls it the project's slug, shows a ticket as <project key>-<number> and
// resolves the same string at /task/by-ticket-id/{ticketId}.
var projectKey = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

// ticketID is the <project key>-<number> a human reads for a numbered task,
// or "" when Kaneo cannot supply one, which leaves the task its legacy name.
// A failed read is an error, not an absent ticket.
func (d *projectDispatcher) ticketID(ctx context.Context, number int) (string, error) {
	if number <= 0 {
		return "", nil
	}
	var project struct {
		ID   string `json:"id"`
		Slug string `json:"slug"`
	}
	if err := d.kaneo(ctx, "/project/"+url.PathEscape(d.project), &project); err != nil {
		return "", err
	}
	if project.ID != d.project {
		return "", fmt.Errorf("project %s read back as %q", d.project, project.ID)
	}
	if !projectKey.MatchString(project.Slug) {
		return "", nil
	}
	return fmt.Sprintf("%s-%d", project.Slug, number), nil
}

// branchSlug is a title as a short branch component: lowercase ASCII words
// joined by hyphens, cut at the last word boundary within slugLimit or at
// slugLimit when there is none, or "" when nothing of the title survives.
// Everything it emits passes git check-ref-format.
func branchSlug(title string) string {
	const slugLimit = 40
	b := make([]byte, 0, len(title))
	for _, r := range strings.ToLower(title) {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			b = append(b, byte(r))
		} else if n := len(b); n > 0 && b[n-1] != '-' {
			b = append(b, '-')
		}
	}
	slug := strings.TrimSuffix(string(b), "-")
	if len(slug) > slugLimit {
		slug = slug[:slugLimit]
		if cut := strings.LastIndexByte(slug, '-'); cut > 0 {
			slug = slug[:cut]
		}
	}
	return slug
}
