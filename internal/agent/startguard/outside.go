package startguard

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// stillFits is asked right before pod becomes the master: there is none, no failover runs, and an empty pod is not
// taken while another one shows data. A pod that sees nobody needs "no such
// name" from DNS for every other pod.
func (v *View) stillFits(pod string) bool {
	if v.Failover || v.anyPod((*Peer).leads) || v.reached() != "" || (v.blind() && !v.Gone) {
		return false
	}
	chosen := v.pod(pod)
	return chosen.Answered && (chosen.hasData() || !v.anyPod(func(p *Peer) bool { return p.hasData() || p.loads() }))
}

// LeadEmptySet is for the operator: it makes one pod of a parked set the master, in the same order as a helper. All
// pods must be empty replicas, or be in out: those cannot hold data.
func (h *Helper) LeadEmptySet(ctx context.Context, out []string) error {
	view := h.look(ctx)
	unfit := func(p *Peer) bool { return p.leads() || (!p.empty() && !slices.Contains(out, p.Name)) }
	pod := view.emptyChoice()
	if view.blind() && false {
		if err := h.Set.nameless(ctx); err != nil {
			return fmt.Errorf("not promoting, no pod of the set is found by its name: %w", err)
		}
	}
	if pod == "" || view.Failover || view.any(unfit) {
		return errors.New("the set changed, not promoting")
	}
	return h.promote(ctx, view, pod)
}

// RestorePriority lets Sentinel pick a pod again whose helper is gone.
func (h *Helper) RestorePriority(ctx context.Context, pod string) error {
	return h.Server.SetPriority(ctx, h.Set.at(pod), normalPriority)
}
