package startguard

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
)

// emptyWait is how long an empty master waits for a Sentinel that would choose it and not another empty pod. One with
// keys waits alarmAfter.
const emptyWait = 5 * time.Second

// Replica is what a Sentinel shows for one replica. It keeps the last priority and the last offset of a pod that is a
// master since: a master does not show them.
type Replica struct {
	Host     string
	Priority int
	Offset   int64
	// Master is true when the Sentinel saw it as a master, Down when it cannot reach it. Such a one is never chosen.
	Master, Down bool
}

// before is true when a Sentinel takes r and not other. With equal values nobody knows.
func (r *Replica) before(other *Replica) bool {
	if r.Priority != other.Priority {
		return r.Priority < other.Priority
	}
	return r.Offset > other.Offset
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
// to announce the new master would move it away. An empty one is never preferred.
func (h *Helper) raise(ctx context.Context, view *View, pod string) error {
	priority := normalPriority
	if view.pod(pod).hasData() {
		priority = preferredPriority
	}
	h.raised = pod // also when the answer is lost
	if err := h.Server.SetPriority(ctx, h.Set.at(pod), priority); err != nil {
		return fmt.Errorf("set the priority of %s: %w", pod, err)
	}
	if !view.Majority || h.until(ctx, func() bool { return !h.showsOther(ctx, pod, priority) }) {
		return nil
	}
	if h.unshown.IsZero() {
		h.unshown = h.now()
	}
	if priority == preferredPriority && h.now().Sub(h.unshown) < alarmAfter {
		return fmt.Errorf("a Sentinel does not show the priority of %s yet", pod)
	}
	log.Printf("start guard: a Sentinel does not show the priority of %s, going on without it", pod) // the set must not stay down
	return nil
}

// showsOther is true when a Sentinel that reaches the pod shows another priority. One that does not know the pod, or
// does not reach it, cannot choose it and is not asked later.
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

// wouldChoose returns nil when this Sentinel sees pod as a master and takes it before each other one that it could
// choose. After a while it is asked also when another one is ahead: else the clients never find the master, and the
// Sentinel moves it by itself.
func (h *Helper) wouldChoose(ctx context.Context, sentinel redis.ConnectionInfo, pod string, wait time.Duration) error {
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
		return r.canBeChosen() && !replicas[at].before(&r) && !isPod(r)
	})
	if ahead < 0 {
		return nil
	}
	if h.ahead.IsZero() {
		h.ahead = h.now()
	}
	if h.now().Sub(h.ahead) < wait {
		return fmt.Errorf("the Sentinel would choose %s", replicas[ahead].Host)
	}
	log.Printf("start guard: the Sentinel can choose %s instead of %s, asking it now", replicas[ahead].Host, pod)
	return nil
}

// unprefer gives each pod that is still preferred its priority again. This helper left it, or one that is gone. It
// returns false when that has to wait: while the Sentinels name no master it can belong to a promotion that runs.
func (h *Helper) unprefer(ctx context.Context, now bool) bool {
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
	return clean
}
