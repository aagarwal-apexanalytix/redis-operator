package startguard

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
)

// Replica is what a Sentinel shows for one replica. Of a pod that is a master since it keeps the last priority that it
// saw, and the last offset: a master does not show them.
type Replica struct {
	Host     string
	Priority int
	// Master is true when the Sentinel saw it as a master, Down when it cannot reach it. Such a one is never chosen.
	Master, Down bool
}

func (r *Replica) canBeChosen() bool { return !r.Down && r.Priority != parkedPriority }

// restPriority is the priority of a pod that nobody is about to promote.
func (p *Peer) restPriority() int {
	if p.empty() && !p.Master && !p.copied() {
		return parkedPriority
	}
	return normalPriority
}

// raise gives pod the priority that it needs as the master, while it is still a replica and shows it. One with data
// must be preferred: another pod with data that follows it is ahead for the Sentinels, and the failover that only has
// to announce the new master would move it away. An empty one is never preferred, the other empty ones are parked.
func (h *Helper) raise(ctx context.Context, view *View, pod string) error {
	priority := preferredPriority
	if !view.pod(pod).hasData() {
		priority = normalPriority
		if err := h.parkOthers(ctx, view, pod); err != nil {
			return err
		}
	}
	h.raised = pod // also when the answer is lost
	if err := h.Server.SetPriority(ctx, h.Set.at(pod), priority); err != nil {
		return fmt.Errorf("set the priority of %s: %w", pod, err)
	}
	if view.Majority && !h.until(ctx, func() bool { return !h.showsOther(ctx, pod, priority) }) {
		log.Printf("start guard: a Sentinel does not show the priority of %s, going on without it", pod) // the set must not stay down
	}
	return nil
}

// parkOthers keeps the Sentinels from choosing another empty pod. One whose helper is gone has the normal priority, it
// gets that again when it has its copy.
func (h *Helper) parkOthers(ctx context.Context, view *View, pod string) error {
	return nil // not written yet
}

func (h *Helper) parkAll(ctx context.Context, view *View, pod string) error {
	for _, p := range view.pods() {
		if p.Name == pod || p.restPriority() != parkedPriority {
			continue
		}
		if now, err := h.Server.Priority(ctx, h.Set.at(p.Name)); err == nil && now == parkedPriority {
			continue
		}
		h.parked = append(h.parked, p.Name) // also when the answer is lost
		if err := h.Server.SetPriority(ctx, h.Set.at(p.Name), parkedPriority); err != nil {
			return fmt.Errorf("set the priority of %s: %w", p.Name, err)
		}
	}
	return nil
}

// unpark returns false while a pod that this helper parked copies. One that is silent starts again some time, or the
// operator finds it.
func (h *Helper) unpark(ctx context.Context, view *View) bool {
	h.parked = slices.DeleteFunc(h.parked, func(pod string) bool {
		p := view.pod(pod)
		if p.Answered && !p.Master && !p.copied() {
			return false
		}
		return !p.Answered || h.Server.SetPriority(ctx, h.Set.at(pod), normalPriority) == nil
	})
	return len(h.parked) == 0
}

// showsOther is true when a Sentinel that reaches the pod shows another priority. One that does not know the pod, or
// does not reach it, is not asked later.
func (h *Helper) showsOther(ctx context.Context, pod string, priority int) bool {
	other := false
	_ = h.eachSentinel(ctx, func(info redis.ConnectionInfo) error {
		replicas, _ := h.Server.Replicas(ctx, info, h.Set.Group)
		for i := range replicas {
			if r := &replicas[i]; !r.Down && r.Priority != priority && h.Set.isPod(ctx, pod, r.Host) {
				other = true
			}
		}
		return errors.New("ask the next one too")
	})
	return other
}

// wouldChoose returns nil when this Sentinel can only choose pod: it sees it as a master and prefers it to each other
// one that it reaches. Offsets do not count, it knows none of a master.
func (h *Helper) wouldChoose(ctx context.Context, sentinel redis.ConnectionInfo, pod string) error {
	return nil // not written yet
}

func (h *Helper) check(ctx context.Context, sentinel redis.ConnectionInfo, pod string) error {
	replicas, err := h.Server.Replicas(ctx, sentinel, h.Set.Group)
	if err != nil {
		return err
	}
	isPod := func(r Replica) bool { return h.Set.isPod(ctx, pod, r.Host) }
	at := slices.IndexFunc(replicas, func(r Replica) bool { return r.Master && !r.Down && isPod(r) })
	if at < 0 {
		return fmt.Errorf("the Sentinel does not see %s as a master yet", pod)
	}
	ahead := slices.IndexFunc(replicas, func(r Replica) bool {
		return r.canBeChosen() && r.Priority <= replicas[at].Priority && !isPod(r)
	})
	if ahead >= 0 {
		return fmt.Errorf("the Sentinel can choose %s instead of %s", replicas[ahead].Host, pod)
	}
	return nil
}

// unprefer gives each pod that is still preferred its priority again. This helper left it, or one that is gone. It
// returns false when that has to wait: while the Sentinels name no master it can belong to a promotion that runs.
func (h *Helper) unprefer(ctx context.Context, now bool) bool {
	return true // not written yet
}

func (h *Helper) giveBack(ctx context.Context, now bool) bool {
	view, clean := h.look(ctx), true
	free := !view.Failover && (now || view.pod(view.Named).leads())
	for _, p := range view.pods() {
		if !p.Answered {
			continue // it gets a new one when it starts again
		}
		priority, err := h.Server.Priority(ctx, h.Set.at(p.Name))
		if err != nil || priority != preferredPriority {
			continue
		}
		if !free {
			clean = false
			continue
		}
		if err := h.Server.SetPriority(ctx, h.Set.at(p.Name), p.restPriority()); err != nil {
			log.Printf("start guard: cannot put the priority of %s back: %v, trying again", p.Name, err)
			clean = false
		}
	}
	return clean && (now || h.unpark(ctx, view))
}
