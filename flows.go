package main

import (
	"context"
	"fmt"
	"slices"

	"github.com/looplab/fsm"
)

// Flow revisions are execution contracts. An incompatible change requires a new
// revision, retaining the old one until its issued commands have drained.
// There is one concrete flow today; no registration framework is needed.
type dispatchFlow struct {
	name    string
	version int
}

const currentFlowVersion = 2

func resolveFlow(name string, version int) (dispatchFlow, error) {
	if name != "default" || (version < 1 || version > currentFlowVersion) {
		return dispatchFlow{}, fmt.Errorf("unsupported dispatch flow %q revision %d", name, version)
	}
	return dispatchFlow{name: name, version: version}, nil
}

func (dispatchFlow) routes() map[string]string          { return routes }
func (dispatchFlow) sweep(column string) (string, bool) { return sweeps(column) }
func (dispatchFlow) ticketFSM(column string) *fsm.FSM   { return newTicketFSM(column) }
func (dispatchFlow) nextWorkflow(ctx context.Context, state workflow, seen workflowObservation) (workflowDecision, error) {
	return nextWorkflow(ctx, state, seen)
}

// workedBefore is true once the card's history shows it in a column past the
// author's intake column, in this flow's board order: work, or a human's
// deliberate drag, put it there. A destination the flow does not know, or
// one Kaneo did not record, counts as worked: when in doubt, never promote.
func (dispatchFlow) workedBefore(work workState) bool {
	intake := slices.Index(ticketColumns, authorColumn)
	for _, column := range work.destinations {
		if at := slices.Index(ticketColumns, column); at < 0 || at > intake {
			return true
		}
	}
	return false
}

func (dispatchFlow) validateBoard(b board) error {
	if b.Data.Columns == nil {
		return fmt.Errorf("board response is missing data.columns")
	}
	counts := make(map[string]int, len(b.Data.Columns))
	for _, col := range b.Data.Columns {
		counts[col.Slug]++
	}
	for _, slug := range ticketColumns {
		if counts[slug] != 1 {
			return fmt.Errorf("default flow requires exactly one %q column (found %d)", slug, counts[slug])
		}
	}
	return nil
}
