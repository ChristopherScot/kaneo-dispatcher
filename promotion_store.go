package main

// The facts daily promotion keeps for itself.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// promotionMap holds the last claimed promotion day and every card
// automation has sent into or taken out of Backlog. It is its own ConfigMap,
// not keys in the command store, for two reasons: every dispatcher version
// reads the command store as commands, so older replicas during a rollout or
// after a rollback must never meet these keys; and the command store is
// archived for space, while these marks must outlive that. Each mark is a
// few dozen bytes, so the map stays small for the life of a board.
const promotionMap = "kaneo-promotion"

const (
	lastPromotionKey = "last"
	attemptedPrefix  = "attempted."
)

var errAlreadyPromoted = errors.New("already promoted today")

func (d *dispatcher) promotionStore(ctx context.Context) (*corev1.ConfigMap, error) {
	if d.workflows == nil {
		return nil, fmt.Errorf("promotion store not configured")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cm, err := d.workflows.Get(ctx, promotionMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: promotionMap}, Data: map[string]string{}}, nil
	}
	return cm, err
}

// lastPromotion is the day of the last claimed promotion, or "".
func lastPromotion(cm *corev1.ConfigMap) (string, error) {
	raw := cm.Data[lastPromotionKey]
	if raw == "" {
		return "", nil
	}
	var day string
	if err := json.Unmarshal([]byte(raw), &day); err != nil {
		return "", fmt.Errorf("%s/%s: %w", promotionMap, lastPromotionKey, err)
	}
	return day, nil
}

// attempted is true once automation has moved the card into or out of
// Backlog.
func attempted(cm *corev1.ConfigMap, id string) bool {
	return cm.Data[attemptedPrefix+id] != ""
}

// markAttempted records that automation moved the card across Backlog's
// edge. Idempotent: a card already marked is left alone.
func (d *dispatcher) markAttempted(ctx context.Context, id string) error {
	return d.updatePromotions(ctx, func(cm *corev1.ConfigMap) (string, any, error) {
		if attempted(cm, id) {
			return "", nil, nil
		}
		return attemptedPrefix + id, d.now().UTC(), nil
	})
}

// claimPromotion records day as promoted, unless it already is. The write is
// conditional on the map's resourceVersion, so of two replicas claiming the
// same day, the second re-reads, finds the claim and gets errAlreadyPromoted.
func (d *dispatcher) claimPromotion(ctx context.Context, day string) error {
	return d.updatePromotions(ctx, func(cm *corev1.ConfigMap) (string, any, error) {
		last, err := lastPromotion(cm)
		if err != nil {
			return "", nil, err
		}
		if last == day {
			return "", nil, errAlreadyPromoted
		}
		return lastPromotionKey, day, nil
	})
}

// updatePromotions applies one key change decided from a fresh read,
// retrying the read and decision on a write conflict. decide returns an empty
// key when there is nothing to write.
func (d *dispatcher) updatePromotions(ctx context.Context, decide func(*corev1.ConfigMap) (key string, value any, err error)) error {
	for attempt := 0; attempt < 5; attempt++ {
		cm, err := d.promotionStore(ctx)
		if err != nil {
			return err
		}
		key, value, err := decide(cm)
		if err != nil || key == "" {
			return err
		}
		err = saveState(ctx, d.workflows, cm, key, value)
		if !apierrors.IsConflict(err) && !apierrors.IsAlreadyExists(err) {
			return err
		}
	}
	return fmt.Errorf("%s remained busy", promotionMap)
}
