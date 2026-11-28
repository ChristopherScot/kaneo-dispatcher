package main

// The one fact daily promotion keeps for itself: which day it last claimed.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
)

// promotionMap holds the last claimed promotion day. It belongs to promotion
// alone: nothing else writes it, and no other path waits on it. It is not a
// key in the command store because every dispatcher version reads that store
// as commands, so older replicas during a rollout or after a rollback must
// never meet it. Whether a card was worked before is not stored here or
// anywhere in the dispatcher: the card's own Kaneo history says so.
const promotionMap = "kaneo-promotion"

const lastPromotionKey = "last"

var errAlreadyPromoted = errors.New("already promoted today")

// promotionClaim is the day a pass claimed and the card it chose, so the map
// shows what the day was spent on even when the move itself failed.
type promotionClaim struct {
	Day  string `json:"day"`
	Card string `json:"card"`
}

// lastPromotion is the last claim, or the zero claim if none was made.
func (d *dispatcher) lastPromotion(ctx context.Context) (promotionClaim, error) {
	cm, err := loadStateMap(ctx, d.maps, promotionMap)
	if err != nil {
		return promotionClaim{}, err
	}
	return readClaim(cm)
}

func readClaim(cm *corev1.ConfigMap) (promotionClaim, error) {
	var claim promotionClaim
	raw := cm.Data[lastPromotionKey]
	if raw == "" {
		return claim, nil
	}
	if err := json.Unmarshal([]byte(raw), &claim); err != nil {
		return promotionClaim{}, fmt.Errorf("%s/%s: %w", promotionMap, lastPromotionKey, err)
	}
	return claim, nil
}

// claimPromotion records day as spent on card, unless the day is already
// claimed, in which case it returns errAlreadyPromoted. The write is
// conditional on the map's resourceVersion, so of two replicas claiming the
// same day, the second re-reads, finds the claim and gets errAlreadyPromoted.
func (d *dispatcher) claimPromotion(ctx context.Context, day, card string) error {
	return updateStateMap(ctx, d.maps, promotionMap, func(cm *corev1.ConfigMap) (stateWrite, error) {
		last, err := readClaim(cm)
		if err != nil {
			return stateWrite{}, err
		}
		if last.Day == day {
			return stateWrite{}, errAlreadyPromoted
		}
		return stateWrite{lastPromotionKey, promotionClaim{Day: day, Card: card}}, nil
	})
}
