package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

type queuedCard struct {
	scope     *projectDispatcher
	card      card
	column    string
	stage     stage
	repo      string
	enteredAt time.Time
	priority  int
	detail    string
}

// queueEntry is how a card on a board becomes a candidate in any queue: its
// priority, its FIFO clock, and the column visit a later move or launch must
// still find. It fails only when nothing dates the card (see workState.clock).
func (d *projectDispatcher) queueEntry(c card, column string, st stage, repo string, work workState, detail string) (queuedCard, error) {
	entered, err := work.clock(c)
	if err != nil {
		return queuedCard{}, err
	}
	c.queueVisit = &work.enteredAt
	return queuedCard{scope: d, card: c, column: column, stage: st, repo: repo, enteredAt: entered, priority: priorityRank(c.Priority), detail: detail}, nil
}

// priorityRank orders cards, lowest rank first. A priority Kaneo adds later,
// or a typo, queues behind everything else rather than holding the card or
// the whole queue.
func priorityRank(priority string) int {
	switch priority {
	case "urgent":
		return 0
	case "high":
		return 1
	case "medium":
		return 2
	case "low":
		return 3
	case "", "no-priority":
		return 4
	default:
		return 5
	}
}

func compareQueuedCards(a, b queuedCard) int {
	if n := cmp.Compare(a.priority, b.priority); n != 0 {
		return n
	}
	if n := a.enteredAt.Compare(b.enteredAt); n != 0 {
		return n
	}
	return strings.Compare(a.card.ID, b.card.ID)
}

// Unacknowledged commands reserve their stage across dispatcher restarts and overlapping replicas.
func (d *dispatcher) stageAvailable(ctx context.Context, cm *corev1.ConfigMap, id, stage, backend string) error {
	var sessionPod string
	for key := range cm.Data {
		if key == id || !isCommandRecord(key) {
			continue
		}
		command, err := readCommand(cm, key)
		if err != nil {
			return err
		}
		if command == nil || command.Stage != stage {
			continue
		}
		if command.MergePR > 0 && command.Outcome != "merge-succeeded" && command.Outcome != "merge-reverted" {
			return errPodBusy
		}
		if command.Phase == "starting" || command.Phase == "reporting" {
			return errPodBusy
		}
		if command.Phase == "issued" && time.Since(command.IssuedAt) < d.unclaimed {
			return errPodBusy
		}
		// Jobs have no shared session-pod lock. A worker from another card
		// can still own the slot after start or after its claim timer expires.
		if command.Phase == "running" || command.Phase == "issued" {
			err := d.checkWorkerJob(ctx, command, id != "")
			if errors.Is(err, errWorkStarted) {
				return errPodBusy
			}
			if err != nil {
				return err
			}
			// A Job launch bypasses the session lock. Check it here if another
			// card may be using it, including after a legacy record rewrite.
			if backend == jobBackend && command.Backend == sessionBackend {
				st, ok := sweeps(command.Column)
				if !ok || st.name() != stage {
					return fmt.Errorf("no session pod for %s command %s in %q", stage, command.ID, command.Column)
				}
				sessionPod = st.pod()
			}
		}
	}
	if sessionPod != "" {
		busy, err := d.podIsBusy(ctx, sessionPod)
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if busy {
			return errPodBusy
		}
	}
	return nil
}
