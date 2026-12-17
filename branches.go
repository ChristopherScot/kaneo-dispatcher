package main

// The one branch a task's work lives on, recorded once and kept.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/retry"
)

// branchMap records one branch name per raw task ID. It is written once,
// when the first command for a task is issued, and never changed: the frozen
// prompts, the PR lookups and every later command read the same name, so an
// edited title or project key cannot move the work to a second branch. It is
// its own ConfigMap because every dispatcher version reads the command store
// as commands (see promotionMap).
const branchMap = "kaneo-branches"

// A key that has no record reads as the legacy name, fix/<task-id>, which
// every card used before branches were recorded. Legacy work keeps that name:
// assignBranch records it when it finds the branch or a PR on GitHub.

// readBranch is the recorded branch for id, or "" if none is recorded.
func readBranch(cm *corev1.ConfigMap, id string) (string, error) {
	raw := cm.Data[id]
	if raw == "" {
		return "", nil
	}
	var branch string
	if err := json.Unmarshal([]byte(raw), &branch); err != nil || branch == "" {
		return "", fmt.Errorf("%s/%s: invalid branch record", branchMap, id)
	}
	return branch, nil
}

// taskBranch is the branch a task's PRs are looked up on: the recorded one,
// or the legacy name for a task recorded before branches were.
func (d *dispatcher) taskBranch(ctx context.Context, id string) (string, error) {
	cm, err := loadStateMap(ctx, d.stateMaps, branchMap)
	if err != nil {
		return "", err
	}
	branch, err := readBranch(cm, id)
	if err != nil || branch != "" {
		return branch, err
	}
	return d.branchPrefix + id, nil
}

// assignBranch is the branch the next command for a task works on. The
// first call for a task decides it and records it; every later call reads
// the record. The decision keeps the legacy name while GitHub holds a branch
// or a PR under it, so an upgrade cannot orphan unfinished work, and
// otherwise names the branch after the ticket a human reads.
func (d *projectDispatcher) assignBranch(ctx context.Context, repo, id string, number int, title string) (string, error) {
	branch, err := d.taskBranch(ctx, id)
	if err != nil {
		return "", err
	}
	legacy := d.branchPrefix + id
	if branch != legacy {
		return branch, nil // recorded
	}
	established, err := d.branchKnown(ctx, repo, legacy)
	if err != nil {
		return "", err
	}
	if !established {
		ticket, err := d.ticketID(ctx, number)
		if err != nil {
			return "", err
		}
		if ticket != "" {
			branch = d.branchPrefix + ticket
			if slug := branchSlug(title); slug != "" {
				branch += "-" + slug
			}
		}
	}
	return d.recordBranch(ctx, id, branch)
}

// branchKnown is whether GitHub holds branch or any PR from it.
func (d *dispatcher) branchKnown(ctx context.Context, repo, branch string) (bool, error) {
	_, err := d.branchSHA(ctx, repo, branch)
	var status *httpStatusError
	if err == nil {
		return true, nil
	}
	if !errors.As(err, &status) || status.Code != http.StatusNotFound {
		return false, err
	}
	pr, err := d.pullRequestOn(ctx, repo, branch)
	return pr != nil, err
}

// recordBranch records branch for id unless a record already exists, and
// returns whichever name is recorded afterwards: of two replicas issuing
// the first command at once, the second reads the first's choice.
func (d *dispatcher) recordBranch(ctx context.Context, id, branch string) (string, error) {
	recorded := ""
	err := retry.OnError(retry.DefaultBackoff, lostRace, func() error {
		cm, err := loadStateMap(ctx, d.stateMaps, branchMap)
		if err != nil {
			return err
		}
		if recorded, err = readBranch(cm, id); err != nil || recorded != "" {
			return err
		}
		recorded = branch
		return saveState(ctx, d.stateMaps, cm, id, branch)
	})
	return recorded, err
}

func lostRace(err error) bool { return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) }

// ticketKey is the shape of a project key that can name a branch. Kaneo
// shows a ticket as <project key>-<number> and resolves the same string at
// /task/by-ticket-id/{ticketId}.
var ticketKey = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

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
	if !ticketKey.MatchString(project.Slug) {
		return "", nil
	}
	return fmt.Sprintf("%s-%d", project.Slug, number), nil
}

// branchSlug is a title as a short branch component: lowercase ASCII words
// joined by hyphens, cut at a word boundary within slugLimit, or "" when
// nothing of the title survives. Everything it emits passes
// git check-ref-format.
func branchSlug(title string) string {
	const slugLimit = 40
	var b []byte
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
