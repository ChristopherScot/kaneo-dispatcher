package main

import (
	"cmp"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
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

// priorityRank orders cards, lowest rank first. A priority Kaneo adds later,
// or a typo, queues behind everything else rather than holding the card or
// the whole queue.
// queueEntry is how a card on a board becomes a candidate in any queue: its
// priority, its FIFO clock (entered, from workState.clock), and the column
// visit a later move or launch must still find.
func (d *projectDispatcher) queueEntry(c card, column string, st stage, repo string, work workState, entered time.Time, detail string) queuedCard {
	c.queueVisit = &work.enteredAt
	return queuedCard{scope: d, card: c, column: column, stage: st, repo: repo, enteredAt: entered, priority: priorityRank(c.Priority), detail: detail}
}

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
func (d *dispatcher) stageAvailable(cm *corev1.ConfigMap, id, stage string) error {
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
	}
	return nil
}
