package startguard

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
)

const (
	helperPause = 2 * time.Second
	// seenLimit bounds the wait for a Sentinel or a pod to show what was just changed.
	seenLimit = 10 * time.Second
)

// Helper runs beside Redis in a pod that started as a replica without data. It ends when Redis has its first copy, or
// is a master that the Sentinels name.
type Helper struct {
	Set             *Set
	Server          Server
	DownAfter       time.Duration
	FailoverTimeout time.Duration

	now   func() time.Time
	sleep func(context.Context, time.Duration)

	since, asked time.Time
	refused      bool
	alarm        string
	// promoted is the pod that this helper made the master, led when it was last seen as one.
	promoted string
	led      time.Time
	repeated time.Time
}

// NewHelper returns the helper of this pod.
func NewHelper(set *Set, downAfter, failoverTimeout time.Duration) *Helper {
	return &Helper{Set: set, Server: server{}, DownAfter: downAfter, FailoverTimeout: failoverTimeout, now: time.Now, sleep: pause}
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// Run looks again and again until its work is done.
func (h *Helper) Run(ctx context.Context) {
	h.since = h.now()
	for ctx.Err() == nil {
		if h.once(ctx) {
			return
		}
		h.sleep(ctx, helperPause)
	}
}

// once returns true when the work is done.
func (h *Helper) once(ctx context.Context) bool {
	self := h.Set.askPodState(ctx, h.Set.Number)
	if self == nil {
		return false // Redis is not up yet, or hangs: the probes deal with that
	}
	view := h.Set.Look(ctx)
	switch {
	case h.promoted != "":
		return h.finish(ctx, view, self)
	case copied(self):
		return h.settle(ctx)
	case self.Master:
		if err := h.announce(ctx, view.Self); err != nil {
			log.Printf("start guard: this pod is master, %v, trying again", err)
			return false
		}
		return h.settle(ctx)
	}
	step := Next(view, h.state())
	h.report(step.Alarm)
	if err := h.act(ctx, view, step); err != nil {
		log.Printf("start guard: %v, trying again", err)
	}
	return false
}

func copied(self *redis.DataState) bool { return !self.Master && self.Linked && !self.Busy }

// finish repeats what comes after a promotion until a majority of the Sentinels names the pod: until then the clients
// do not find it. When the pod is no master any more, the helper starts again with a full wait.
func (h *Helper) finish(ctx context.Context, view *View, self *redis.DataState) bool {
	leads, silent := self.Master, false
	if other := view.peer(h.promoted); other != nil {
		leads, silent = other.leads(), !other.Answered
	}
	switch {
	case leads:
		h.led = h.now()
	case silent && h.now().Sub(h.led) < Limit(h.DownAfter, h.FailoverTimeout):
		return false // that can pass
	default:
		log.Printf("start guard: %s is not the master any more, starting again", h.promoted)
		h.promoted, h.since, h.asked, h.refused = "", h.led, time.Time{}, false
		return false
	}
	if h.now().Sub(h.repeated) < seenLimit {
		return false
	}
	h.repeated = h.now()
	announced := h.announce(ctx, h.promoted)
	if err := errors.Join(announced, h.link(ctx, view.leftOver(self, h.promoted), h.promoted)); err != nil {
		log.Printf("start guard: %s is promoted, %v, trying again", h.promoted, err)
		return false
	}
	return (h.promoted == view.Self || copied(self)) && h.settle(ctx)
}

func (h *Helper) state() Parked {
	state := Parked{
		For: h.now().Sub(h.since), Limit: Limit(h.DownAfter, h.FailoverTimeout),
		Refused: h.refused, FailoverTimeout: h.FailoverTimeout,
	}
	if !h.asked.IsZero() {
		state.Asked = max(h.now().Sub(h.asked), time.Nanosecond)
	}
	return state
}

func (h *Helper) report(alarm string) {
	if alarm != "" && alarm != h.alarm {
		log.Printf("start guard: ALARM: %s", alarm)
	}
	h.alarm = alarm
}

// settle lets Sentinel pick this pod again: it has a full copy, or it is the master that the Sentinels name.
func (h *Helper) settle(ctx context.Context) bool {
	if err := h.Server.SetPriority(ctx, h.Set.at(h.Set.pod(h.Set.Number)), normalPriority); err != nil {
		log.Printf("start guard: cannot put the priority back: %v, trying again", err)
		return false
	}
	log.Print("start guard: this pod has its place in the set, done")
	return true
}

func (h *Helper) act(ctx context.Context, view *View, step Step) error {
	switch step.Act {
	case Ask:
		h.asked = h.now()
		if err := h.failover(ctx); err != nil {
			h.refused = true
			return fmt.Errorf("a Sentinel refuses the failover: %w", err)
		}
	case Promote:
		return h.promote(ctx, view, step.Pod)
	case Stay:
	}
	return nil
}

// promote makes pod the master and lets the Sentinels learn it before the other pods follow. A pod that the
// Sentinels name already is accepted at once. For another one they must have seen the normal priority while it is
// still a replica: a master does not show it.
func (h *Helper) promote(ctx context.Context, view *View, pod string) error {
	if view.Named != pod {
		if err := h.Server.SetPriority(ctx, h.Set.at(pod), normalPriority); err != nil {
			return fmt.Errorf("set the priority of %s: %w", pod, err)
		}
		if view.Majority && !h.until(ctx, func() bool { return h.prioritySeen(ctx, pod) }) {
			log.Printf("start guard: no Sentinel shows the priority of %s yet", pod)
		}
	}
	if !h.Set.Look(ctx).stillFits(pod) {
		return errors.New("the set changed, not promoting")
	}
	target := h.Set.at(pod)
	if err := h.Set.Client.Connect(&target).StopReplication(ctx); err != nil {
		return fmt.Errorf("promote %s: %w", pod, err)
	}
	log.Printf("start guard: promoted %s", pod)
	h.promoted, h.led = pod, h.now()
	var announced error
	if view.Majority {
		announced = h.announce(ctx, pod)
	}
	return errors.Join(announced, h.link(ctx, view.followers(), pod)) // also when the Sentinels refuse
}

// announce asks for a failover only when the Sentinels name another pod: else it would move the master away.
func (h *Helper) announce(ctx context.Context, pod string) error {
	view := h.Set.Look(ctx)
	if !view.Majority {
		return errors.New("no majority of the Sentinels answers")
	}
	if view.Named == pod {
		return nil
	}
	if named := view.peer(view.Named); named != nil && named.leads() {
		return fmt.Errorf("the Sentinels name %s and that is a master, not moving it", named.Name)
	}
	if !view.Failover {
		if err := h.failover(ctx); err != nil {
			return fmt.Errorf("a Sentinel refuses to move to %s: %w", pod, err)
		}
	}
	if !h.until(ctx, func() bool { return h.Set.Look(ctx).Named == pod }) {
		return fmt.Errorf("the Sentinels do not name %s yet", pod)
	}
	return nil
}

func (h *Helper) link(ctx context.Context, names []string, master string) error {
	var failed []error
	for _, name := range names {
		if name != master {
			failed = append(failed, h.Server.Follow(ctx, h.Set.at(name), h.Set.Host(master), h.Set.Redis.Port))
		}
	}
	return errors.Join(failed...)
}

func (h *Helper) until(ctx context.Context, done func() bool) bool {
	for end := h.now().Add(seenLimit); h.now().Before(end) && ctx.Err() == nil; h.sleep(ctx, time.Second) {
		if done() {
			return true
		}
	}
	return false
}

func (h *Helper) prioritySeen(ctx context.Context, pod string) bool {
	return h.eachSentinel(ctx, func(info redis.ConnectionInfo) error {
		seen, err := h.Server.SeenPriority(ctx, info, h.Set.Group, func(host string) bool { return h.Set.isPod(ctx, pod, host) })
		if err == nil && seen != normalPriority {
			err = errors.New("still the old priority")
		}
		return err
	}) == nil
}

// failover asks the next Sentinel only when the last one did not start a failover for sure: a second one could move
// the master away again.
func (h *Helper) failover(ctx context.Context) error {
	return h.eachSentinel(ctx, func(info redis.ConnectionInfo) error {
		err := h.Set.Client.Connect(&info).SentinelFailover(ctx, h.Set.Group)
		if err != nil && canRun(err) {
			log.Printf("start guard: a failover runs or can run: %v", err)
			return nil
		}
		return err
	})
}

// canRun is false when the Sentinel refused or was never reached. INPROG says that a failover runs, and after a lost
// answer nobody knows.
func canRun(err error) bool {
	if redis.IsRefused(err) {
		return strings.HasPrefix(err.Error(), "INPROG")
	}
	var network *net.OpError
	return !errors.As(err, &network) || network.Op != "dial"
}

// eachSentinel stops at the first one that has no error.
func (h *Helper) eachSentinel(ctx context.Context, ask func(redis.ConnectionInfo) error) error {
	hosts, err := h.Set.Resolve(ctx, h.Set.Service)
	if err != nil {
		return err
	}
	err = errors.New("no Sentinel found")
	for _, host := range hosts {
		info := h.Set.Sentinel
		info.Host = host
		if err = ask(info); err == nil {
			return nil
		}
	}
	return err
}
