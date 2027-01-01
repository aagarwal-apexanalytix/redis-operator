package startguard

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
)

const (
	helperPause = 2 * time.Second
	// pauseSpread is the most that is added to a pause, by chance. A Redis that hangs has a beat of its own, 6 s without
	// DNS: in step with it every question would come at the same bad moment.
	pauseSpread = time.Second
	// alarmAgain is when an alarm that goes on is written again.
	alarmAgain = 10 * time.Minute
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

	waits
	alarm   string
	alarmed time.Time // when it was written last
	// raised is the pod that got its priority for a promotion that did not come yet, parked are the empty ones that
	// lost theirs for it.
	raised string
	parked []string
	// promoted is the pod that this helper made the master, led when it was last seen as one.
	promoted string
	led      time.Time
	repeated time.Time
	unnamed  time.Time // since when the Sentinels do not name the master that this helper looks after
	mute     time.Time // since when the own Redis does not answer
	settling time.Time // since when only a priority keeps this helper from its end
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
		h.sleep(ctx, nextPause())
	}
}

func nextPause() time.Duration {
	return helperPause + rand.N(pauseSpread) //nolint:gosec // it only has to differ
}

// look asks everybody, this pod too. Each command that changes a pod or asks for a failover needs a new one. The waits
// count from what was seen last: a helper can run for long beside a working master, when its copy is slow. This pod
// comes first, because its answer can take ownLimit: what the others say is not older than it has to be.
func (h *Helper) look(ctx context.Context) *View {
	var me *Peer
	if h.Set.Number >= 0 {
		own := h.Set.askPod(ctx, h.Set.Number)
		me = &own
		h.heardOwn(own.Answered)
	}
	view := h.Set.Look(ctx)
	view.Me = me
	h.count(view, h.now())
	return view
}

// reportMute is for a round without an answer of the own Redis. Nothing can be done then, but it is never silent.
func (h *Helper) reportMute(view *View) {
	switch now := h.now(); {
	case now.Sub(h.mute) >= alarmAfter && view.blind():
		h.report("the Redis of this pod does not answer its helper; " + h.state().lonely())
	case now.Sub(h.mute) >= alarmAfter:
		h.report("the Redis of this pod does not answer its helper")
	case view.blind() && now.Sub(h.alone) >= alarmAfter:
		h.report(h.state().lonely())
	}
}

func (h *Helper) heardOwn(answered bool) {
	switch {
	case answered:
		h.mute = time.Time{}
	case h.mute.IsZero():
		h.mute = h.now()
	}
}

// once returns true when the work is done.
func (h *Helper) once(ctx context.Context) bool {
	view := h.look(ctx)
	if !view.Me.Answered { // Redis is not up yet, or hangs: the probes deal with that
		h.reportMute(view)
		return false
	}
	if err := h.lower(ctx, view); err != nil {
		log.Printf("start guard: %v, trying again", err)
	}
	if empty, holder := h.wrongMaster(ctx, view); holder != "" {
		if err := h.stepBack(ctx, view, empty, holder); err != nil {
			log.Printf("start guard: %s must become the master instead of %s: %v, trying again", holder, empty, err)
		}
		return false
	}
	switch {
	case h.promoted != "":
		return h.finish(ctx, view, h.promoted)
	case view.Me.Master:
		return h.finish(ctx, view, view.Self)
	case view.Me.copied() && !h.emptyChain(ctx, view):
		return h.settle(ctx)
	}
	h.settling = time.Time{}
	step := Next(view, h.state())
	h.report(step.Alarm)
	if err := h.act(ctx, view, step); err != nil {
		log.Printf("start guard: %v, trying again", err)
	}
	return false
}

// finish repeats what comes after a promotion until a majority of the Sentinels names the pod: until then the clients
// do not find it. When the pod is no master any more, the helper starts again with a full wait.
func (h *Helper) finish(ctx context.Context, view *View, pod string) bool {
	h.reportUnnamed(view, pod)
	master := view.pod(pod)
	switch {
	case master.leads():
		h.led = h.now()
	case !master.Answered && h.now().Sub(h.led) < Limit(h.DownAfter, h.FailoverTimeout):
		return false // that can pass
	default:
		log.Printf("start guard: %s is not the master any more, starting again", pod)
		h.startAgain()
		return false
	}
	if h.now().Sub(h.repeated) < seenLimit {
		return false
	}
	h.repeated = h.now()
	if err := errors.Join(h.announce(ctx, pod), h.linkAll(ctx, pod)); err != nil {
		log.Printf("start guard: %s is promoted, %v, trying again", pod, err)
		return false
	}
	return (pod == view.Self || view.Me.copied()) && h.settle(ctx)
}

// reportUnnamed is the only alarm for clients that find no master although there is one: the operator sees a master.
func (h *Helper) reportUnnamed(view *View, pod string) {
	switch {
	case view.names(pod):
		if !h.unnamed.IsZero() {
			h.unnamed = time.Time{}
			h.report("")
		}
	case h.unnamed.IsZero():
		h.unnamed = h.now()
	case h.now().Sub(h.unnamed) >= alarmAfter:
		h.report("the Sentinels do not name the master " + pod + ", clients that ask them do not find it")
	}
}

// startAgain leaves since as it is: count keeps it right all the time.
func (h *Helper) startAgain() {
	h.promoted, h.asked, h.refused, h.unnamed = "", time.Time{}, false, time.Time{}
}

func (h *Helper) state() Parked {
	state := h.waits.state(h.now())
	state.Limit, state.FailoverTimeout = Limit(h.DownAfter, h.FailoverTimeout), h.FailoverTimeout
	return state
}

// report writes an alarm when it is new, again while it goes on, and one line when there is none any more.
func (h *Helper) report(alarm string) {
	switch {
	case alarm != "" && (alarm != h.alarm || h.now().Sub(h.alarmed) >= alarmAgain):
		log.Printf("start guard: ALARM: %s", alarm)
		h.alarmed = h.now()
	case alarm == "" && h.alarm != "" && false:
		log.Printf("start guard: no alarm any more, the last one was: %s", h.alarm)
	}
	h.alarm = alarm
}

// mustStayParked is true while there is a master that the Sentinels do not name: a copy of it would be chosen instead.
// It ends after the limit, with all pods parked no Sentinel could ever choose one.
func (h *Helper) mustStayParked(view *View) bool {
	pods := view.pods()
	at := slices.IndexFunc(pods, func(p Peer) bool { return p.leads() })
	if at < 0 || view.Majority && view.pod(view.Named).leads() {
		return false
	}
	h.reportUnnamed(view, pods[at].Name)
	return h.now().Sub(h.unnamed) < Limit(h.DownAfter, h.FailoverTimeout)
}

// settle lets Sentinel pick this pod again: it has a full copy, or it is the master that the Sentinels name.
func (h *Helper) settle(ctx context.Context) bool {
	if h.mustStayParked(h.look(ctx)) {
		return false
	}
	if err := h.Server.SetPriority(ctx, h.Set.at(h.Set.pod(h.Set.Number)), normalPriority); err != nil {
		log.Printf("start guard: cannot put the priority back: %v, trying again", err)
		return false
	}
	if !h.unprefer(ctx, false) || !h.unpark(ctx, h.look(ctx)) {
		if h.settling.IsZero() {
			h.settling = h.now()
		}
		if h.now().Sub(h.settling) >= 100*alarmAfter {
			h.report("the priority of a pod cannot be put back yet: no master is named, or a pod still copies")
		}
		return false
	}
	h.report("")
	log.Print("start guard: this pod has its place in the set, done")
	return true
}

func (h *Helper) act(ctx context.Context, view *View, step Step) error {
	if step.Act != Stay {
		h.unprefer(ctx, true) // each helper has its own time to act, so this is from one that is gone
	}
	switch step.Act {
	case Ask:
		h.asked = h.now()
		if err := h.failover(ctx, func() error { return h.look(ctx).stillParked() }, nil); err != nil {
			var stop stopError
			h.refused = !errors.As(err, &stop)
			return fmt.Errorf("a Sentinel refuses the failover: %w", err)
		}
	case Promote:
		return h.promote(ctx, view, step.Pod)
	case Stay:
	}
	return nil
}

// promote makes pod the master and lets the Sentinels learn it before the other pods follow. A pod that the
// Sentinels name already is accepted at once.
func (h *Helper) promote(ctx context.Context, view *View, pod string) error {
	if view.Named != pod {
		if err := h.raise(ctx, view, pod); err != nil {
			return h.giveUp(ctx, err)
		}
	}
	// Only a pod that is alone goes on without an answer, and only while it still is.
	if now := h.look(ctx); now.blind() != view.blind() || !now.stillFits(pod) {
		return h.giveUp(ctx, errors.New("the set changed, not promoting"))
	}
	if err := h.lead(ctx, pod); err != nil {
		return h.giveUp(ctx, err)
	}
	var announced error
	if view.Majority {
		announced = h.announce(ctx, pod)
	}
	return errors.Join(announced, h.linkAll(ctx, pod)) // also when the Sentinels refuse
}

func (h *Helper) lead(ctx context.Context, pod string) error {
	target := h.Set.at(pod)
	if err := h.Set.Client.Connect(&target).StopReplication(ctx); err != nil {
		return fmt.Errorf("promote %s: %w", pod, err)
	}
	log.Printf("start guard: promoted %s", pod)
	h.promoted, h.led, h.since, h.raised = pod, h.now(), h.now(), ""
	return nil
}

func (h *Helper) giveUp(ctx context.Context, why error) error {
	return errors.Join(why, h.lower(ctx, h.look(ctx)))
}

// lower takes the priority back from a pod that was not promoted, else Sentinel can pick an empty one, or goes on to
// prefer one with data. When the pod does not answer, the next round does it.
func (h *Helper) lower(ctx context.Context, view *View) error {
	p := view.pod(h.raised)
	if h.raised == "" || !p.Answered || p.Busy {
		return nil
	}
	if priority := p.restPriority(); priority == parkedPriority || p.hasData() {
		if err := h.Server.SetPriority(ctx, h.Set.at(p.Name), priority); err != nil {
			return fmt.Errorf("take the priority of %s back: %w", p.Name, err)
		}
	}
	h.raised = ""
	return nil
}

// announce asks for a failover only when the Sentinels name another pod, else it would move the master away, and only a
// Sentinel that chooses this pod. When there is none, the helper asks again later.
func (h *Helper) announce(ctx context.Context, pod string) error {
	mayAsk := func() error { return h.mayAnnounce(ctx, h.look(ctx), pod) }
	fits := func(info redis.ConnectionInfo) error { return h.wouldChoose(ctx, info, pod) }
	err := h.failover(ctx, mayAsk, fits)
	if errors.Is(err, errNamed) {
		return nil
	}
	if err != nil && !errors.Is(err, errRuns) {
		return fmt.Errorf("cannot announce %s: %w", pod, err)
	}
	if !h.until(ctx, func() bool { return h.look(ctx).names(pod) }) {
		return fmt.Errorf("the Sentinels do not name %s yet", pod)
	}
	return nil
}

var (
	errNamed = errors.New("the Sentinels name it already")
	errRuns  = errors.New("a failover runs")
)

// mayAnnounce is asked directly before each command to a Sentinel.
func (h *Helper) mayAnnounce(ctx context.Context, view *View, pod string) error {
	switch named := view.pod(view.Named); {
	case !view.Majority:
		return errors.New("no majority of the Sentinels answers")
	case view.names(pod):
		return errNamed
	case named.leads():
		return fmt.Errorf("the Sentinels name %s and that is a master, not moving it", named.Name)
	case view.reached() != "":
		return fmt.Errorf("the Sentinels name %s and reach it, not moving the master", named.Name)
	case view.Failover:
		return errRuns
	}
	return h.dataWins(ctx, view, pod)
}

// dataWins returns an error when the switch to master is not complete and another pod has data, or can have it in a
// moment. It is complete when a majority names the master, or when that has keys: then clients wrote to it.
func (h *Helper) dataWins(ctx context.Context, view *View, master string) error {
	m := view.pod(master)
	if !m.leads() {
		return fmt.Errorf("%s is no master now", master)
	}
	if m.Keys > 0 || view.names(master) {
		return nil
	}
	if holder := h.holder(ctx, view, master); holder != "" {
		return fmt.Errorf("%s has data and %s has none", holder, master)
	}
	for _, p := range view.pods() {
		if p.loads() && (p.Keys > 0 || !h.follows(ctx, &p, master)) {
			return fmt.Errorf("%s loads or copies and can have data", p.Name)
		}
	}
	return nil
}

// linkAll makes the other pods replicas of master.
func (h *Helper) linkAll(ctx context.Context, master string) error {
	var failed []error
	for _, p := range h.look(ctx).pods() {
		if p.Name != master && p.Answered {
			failed = append(failed, h.link(ctx, p.Name, master))
		}
	}
	return errors.Join(failed...)
}

// link looks again first. It leaves a pod alone that is a master, that has its link, or that has data which master
// does not have. It links nothing while the Sentinels reach another master: the pod belongs to that one.
func (h *Helper) link(ctx context.Context, pod, master string) error {
	view := h.look(ctx)
	if named := view.reached(); named != "" {
		return fmt.Errorf("the Sentinels name %s and reach it, not linking %s to %s", named, pod, master)
	}
	if err := h.dataWins(ctx, view, master); err != nil {
		return err
	}
	p, m := view.pod(pod), view.pod(master)
	other := func(p *Peer) bool { return p.leads() && p.Name != master }
	if !p.Answered || p.Busy || view.anyPod(other) || (p.Linked && h.follows(ctx, p, master)) || !m.covers(p) {
		return nil
	}
	return h.Server.Follow(ctx, h.Set.at(pod), h.Set.Host(master), h.Set.Redis.Port)
}

func (h *Helper) until(ctx context.Context, done func() bool) bool {
	for end := h.now().Add(seenLimit); h.now().Before(end) && ctx.Err() == nil; h.sleep(ctx, time.Second) {
		if done() {
			return true
		}
	}
	return false
}

// failover asks the next Sentinel only when the last one did not start a failover for sure: a second one could move
// the master away again. It looks again before each of them, and leaves out one that does not fit.
func (h *Helper) failover(ctx context.Context, mayAsk func() error, fits func(redis.ConnectionInfo) error) error {
	return h.eachSentinel(ctx, func(info redis.ConnectionInfo) error {
		if err := mayAsk(); err != nil {
			return stopError{err}
		}
		if fits != nil {
			if err := fits(info); err != nil {
				return err
			}
		}
		err := h.Set.Client.Connect(&info).SentinelFailover(ctx, h.Set.Group)
		if err != nil && canRun(err) {
			log.Printf("start guard: a failover runs or can run: %v", err)
			return nil
		}
		return err
	})
}

// stopError keeps the helper from asking the next Sentinel.
type stopError struct{ error }

func (e stopError) Unwrap() error { return e.error }

// canRun is false when the Sentinel refused or was never reached. INPROG says that a failover runs, and after a lost
// answer nobody knows.
func canRun(err error) bool {
	if redis.IsRefused(err) {
		return strings.HasPrefix(err.Error(), "INPROG")
	}
	var network *net.OpError
	return !errors.As(err, &network) || network.Op != "dial"
}

// eachSentinel stops at the first one that has no error, or a stopError.
func (h *Helper) eachSentinel(ctx context.Context, ask func(redis.ConnectionInfo) error) error {
	hosts, err := h.Set.find(ctx, h.Set.Service)
	if err != nil {
		return err
	}
	err = errors.New("no Sentinel found")
	for _, host := range hosts {
		info := h.Set.Sentinel
		info.Host = host
		err = ask(info)
		var stop stopError
		if err == nil || errors.As(err, &stop) {
			return err
		}
	}
	return err
}
