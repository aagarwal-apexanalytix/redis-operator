package startguard

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
)

// follows is true for a replica of master, also while the link is not up.
func (h *Helper) follows(ctx context.Context, p *Peer, master string) bool {
	return !p.Master && p.Upstream != "" && h.Set.isPod(ctx, master, p.Upstream)
}

// emptyChain is true when this pod has an empty copy of a pod that is no master, for example of one that stepped down.
func (h *Helper) emptyChain(ctx context.Context, view *View) bool {
	return view.Me.Keys == 0 && slices.ContainsFunc(view.Peers, func(p Peer) bool {
		return !p.leads() && h.follows(ctx, view.Me, p.Name)
	})
}

// holder returns the pod with the most data that did not get it from master, "" when there is none.
func (h *Helper) holder(ctx context.Context, view *View, master string) string {
	others := &View{}
	for _, p := range view.pods() {
		if p.Name != master && (!p.Linked || !h.follows(ctx, &p, master)) {
			others.Peers = append(others.Peers, p)
		}
	}
	if best := others.mostData(); best != nil {
		return best.Name
	}
	return ""
}

// wrongMaster finds an empty master that the Sentinels do not name, and the pod that must be the master instead. That
// comes from the look alone: another helper can have made it, or this one before a restart.
func (h *Helper) wrongMaster(ctx context.Context, view *View) (empty, holder string) {
	if view.reached() != "" {
		return "", "" // the set has its master, Sentinel makes the empty one a replica
	}
	for _, p := range view.pods() {
		if p.leads() && p.empty() && !view.names(p.Name) {
			if holder = h.holder(ctx, view, p.Name); holder != "" {
				return p.Name, holder
			}
		}
	}
	return "", ""
}

// stepBack makes holder the master instead of the empty one. The empty one steps down first, so that the helper can
// be stopped between any two commands: there are never two masters, and holder never follows an empty pod.
func (h *Helper) stepBack(ctx context.Context, view *View, empty, holder string) error {
	h.report(fmt.Sprintf("pod %s is back with data and master %s has none: %s becomes the master", holder, empty, holder))
	if view.Failover {
		return errRuns
	}
	if err := h.setPriorities(ctx, view, holder); err != nil {
		return err
	}
	if err := h.stillWrong(ctx, empty, holder); err != nil {
		return err
	}
	h.startAgain() // from here on the set is parked: without holder the normal wait counts
	if err := h.Server.Follow(ctx, h.Set.at(empty), h.Set.Host(holder), h.Set.Redis.Port); err != nil {
		return fmt.Errorf("%s does not step down: %w", empty, err)
	}
	log.Printf("start guard: %s stepped down", empty)
	leads := false
	if !h.until(ctx, func() bool {
		now := h.look(ctx)
		leads = now.pod(holder).leads()
		return now.canLead(holder)
	}) {
		return errors.New("the set changed, not promoting")
	}
	if leads {
		h.promoted, h.led = holder, h.now()
	} else if err := h.lead(ctx, holder); err != nil { // a failover could pick the empty one: the Sentinels know its old priority
		return err
	}
	return h.linkAll(ctx, holder)
}

func (h *Helper) setPriorities(ctx context.Context, view *View, holder string) error {
	for _, p := range view.pods() {
		if p.empty() {
			if err := h.Server.SetPriority(ctx, h.Set.at(p.Name), parkedPriority); err != nil {
				return fmt.Errorf("set the priority of %s: %w", p.Name, err)
			}
		}
	}
	if err := h.Server.SetPriority(ctx, h.Set.at(holder), normalPriority); err != nil {
		return fmt.Errorf("set the priority of %s: %w", holder, err)
	}
	return nil
}

// stillWrong looks again before the empty master steps down. When it has keys by now, clients wrote to it: it stays.
func (h *Helper) stillWrong(ctx context.Context, empty, holder string) error {
	view := h.look(ctx)
	if p := view.pod(empty); p.leads() && p.Keys > 0 {
		return errors.Join(fmt.Errorf("%s has keys now and stays the master", empty), h.Server.SetPriority(ctx, h.Set.at(empty), normalPriority))
	}
	if view.Failover {
		return errRuns
	}
	if e, d := h.wrongMaster(ctx, view); e != empty || d != holder {
		return errors.New("the set changed")
	}
	return nil
}
