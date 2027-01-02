package startguard

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
)

var errNoSuchName = &net.DNSError{Err: "no such host", IsNotFound: true}

// world is a set of three pods with three Sentinels that agree. All of it changes by the commands of the helper only.
type world struct {
	pods       map[string]*redis.DataState
	priority   map[string]int
	named      string
	noSentinel bool
	answer     error // what the Sentinels say to a failover, nil when they do it
	log        []string
	then       map[time.Duration]func() // what happens at a time after the start
	after      func(command string)     // what happens after each command, a panic stops the helper
	unseen     string                   // a pod that the Sentinels cannot choose yet
	failover   bool                     // a Sentinel runs one
	up         int                      // how many Sentinels reach the named pod although no pod does
	seen       map[string]map[string]look
	late       func(sentinel, pod string) bool // is true while a Sentinel does not look at a pod
	asked      []string                        // the Sentinels that got a request for a failover
	own        ownRedis
	dnsFault   error                 // what each lookup says, except that of the own name. No pod is reached then
	hidden     bool                  // no pod reaches another one, DNS says that there is none
	listed     func(pod string) bool // is true when DNS has an address for a pod
	unanswered string                // a pod whose name alone gets no answer
	half       error                 // what the second question about a name says when the first one found none
}

// look is what one Sentinel saw last of a replica.
type look struct {
	Replica
	offset int64
}

// before is true when a Sentinel takes l and not other.
func (l *look) before(other *look) bool {
	if l.Priority != other.Priority {
		return l.Priority < other.Priority
	}
	return l.offset > other.offset
}

// info lets each Sentinel look at its replicas. Of a master it keeps the last priority and offset, as Sentinel does.
func (w *world) info() {
	if w.noSentinel {
		return
	}
	if w.seen == nil {
		w.seen = map[string]map[string]look{"s-0": {}, "s-1": {}, "s-2": {}}
	}
	for sentinel, replicas := range w.seen {
		delete(replicas, w.named)
		for _, name := range names {
			if name == w.named {
				continue
			}
			r, known := replicas[name]
			if !known {
				r = look{Replica: Replica{Host: name + "." + domain, Priority: normalPriority}}
			}
			if w.late == nil || !w.late(sentinel, name) {
				w.show(name, &r)
			}
			replicas[name] = r
		}
	}
}

func (w *world) show(name string, r *look) {
	p := w.pods[name]
	r.Down = p == nil || name == w.unseen
	if p == nil {
		return
	}
	if r.Master = p.Master; !p.Master {
		r.Priority, r.offset = w.priority[name], p.Offset
	}
}

func (w *world) did(command string) {
	w.log = append(w.log, command)
	w.info()
	if w.after != nil {
		w.after(command)
	}
}

func (w *world) follow(pod, master string) {
	p, m := w.pods[pod], w.pods[master]
	p.Master, p.Linked, p.Upstream = false, false, master+"."+domain
	if m.Master || m.Linked { // else Redis answers NOMASTERLINK
		p.Linked, p.Keys = true, m.Keys
	}
}

func (w *world) lead(pod string) {
	p := w.pods[pod]
	p.Master, p.Linked, p.Upstream = true, false, ""
	for name, other := range w.pods {
		if other.Upstream == pod+"."+domain {
			w.follow(name, pod)
		}
	}
}

// refusal is an answer of a Sentinel, not a lost connection.
type refusal string

func (r refusal) Error() string { return string(r) }

func (refusal) RedisError() {}

type worldServer struct {
	redis.Service
	w    *world
	host string
}

func podOf(host string) string { return host[:3] }

func (w *world) Connect(info *redis.ConnectionInfo) redis.Service {
	return worldServer{w: w, host: info.Host}
}

func (s worldServer) DataState(context.Context) (redis.DataState, error) {
	if pod := s.w.pods[podOf(s.host)]; pod != nil {
		return *pod, nil
	}
	return redis.DataState{}, errors.New("no answer")
}

func (s worldServer) SentinelMaster(context.Context, string) (map[string]string, error) {
	fields := says(s.w.named + "." + domain)
	if number, _ := strconv.Atoi(s.host[2:]); s.w.pods[s.w.named] == nil && number >= s.w.up {
		fields["flags"] = "master,s_down,o_down"
	}
	if s.w.failover {
		fields["flags"] = "master,failover_in_progress"
	}
	return fields, nil
}

func (s worldServer) StopReplication(context.Context) error {
	s.w.lead(podOf(s.host))
	s.w.did("promote " + podOf(s.host))
	return nil
}

func (w *world) choice(sentinel string) (best string) {
	for _, name := range names {
		r, known := w.seen[sentinel][name]
		if !known || r.Down || r.Priority == parkedPriority {
			continue
		}
		if other := w.seen[sentinel][best]; best == "" || r.before(&other) {
			best = name
		}
	}
	return best
}

// SentinelFailover chooses like Sentinel: the lowest priority but never 0, then the highest offset. All others follow.
func (s worldServer) SentinelFailover(context.Context, string) error {
	s.w.asked = append(s.w.asked, s.host)
	s.w.did("failover")
	if s.w.answer != nil {
		return s.w.answer
	}
	best := s.w.choice(s.host)
	if best == "" {
		return refusal("NOGOODSLAVE")
	}
	s.w.named = best
	s.w.lead(best)
	for name := range s.w.pods {
		if name != best && name != s.w.unseen {
			s.w.follow(name, best)
		}
	}
	return nil
}

func (w *world) SetPriority(_ context.Context, to redis.ConnectionInfo, priority int) error {
	w.priority[podOf(to.Host)] = priority
	w.did("priority " + podOf(to.Host))
	return nil
}

func (w *world) Follow(_ context.Context, to redis.ConnectionInfo, host, _ string) error {
	w.follow(podOf(to.Host), podOf(host))
	w.did(podOf(to.Host) + " follows " + podOf(host))
	return nil
}

func (w *world) Priority(_ context.Context, from redis.ConnectionInfo) (int, error) {
	return w.priority[podOf(from.Host)], nil
}

func (w *world) Replicas(_ context.Context, sentinel redis.ConnectionInfo, _ string) (replicas []Replica, _ error) {
	w.info()
	for _, seen := range w.seen[sentinel.Host] {
		replicas = append(replicas, seen.Replica)
	}
	return replicas, nil
}

func (w *world) confirm(set *Set) func(ctx context.Context, host string) ([]string, error) {
	return func(ctx context.Context, host string) ([]string, error) {
		if w.half != nil {
			return nil, w.half
		}
		return set.Resolve(ctx, host)
	}
}

func helperOf(w *world, number int) (*Helper, *clock) {
	c := newClock()
	set := setFor(fakeNet{})
	from := fromPod{world: w, self: set.pod(number), clock: c, began: c.now()}
	set.Client, set.Number = from, number
	set.Resolve = func(_ context.Context, host string) ([]string, error) {
		switch {
		case host == set.pod(number)+"."+domain+".":
			return []string{"10.0.0.1"}, nil // from the hosts file
		case w.dnsFault != nil:
			return nil, w.dnsFault
		case w.unanswered != "" && host == w.unanswered+"."+domain+".":
			return nil, errDNSSilent
		case w.listed != nil && host != "sentinels" && w.listed(strings.TrimSuffix(host, "."+domain+".")):
			return []string{"10.0.0.9"}, nil
		case host == "sentinels" && !w.noSentinel:
			return []string{"s-0", "s-1", "s-2"}, nil
		}
		return nil, errNoSuchName
	}
	set.Confirm = w.confirm(set)
	h := NewHelper(set, 5*time.Second, 30*time.Second)
	h.Server, h.now, h.sleep, h.since = from, c.now, c.sleep, c.now()
	return h, c
}

// help runs the helper of r-0 for at most the given time and returns when it was done, 0 when it was not.
func help(w *world, most time.Duration) time.Duration { return helpAs(w, 0, most) }

func helpAs(w *world, number int, most time.Duration) time.Duration {
	h, c := helperOf(w, number)
	begin := c.now()
	for c.since(begin) <= most {
		for at, change := range w.then {
			if c.since(begin) >= at {
				delete(w.then, at)
				change()
			}
		}
		if h.once(context.Background()) {
			return c.since(begin)
		}
		c.sleep(context.Background(), helperPause)
	}
	return 0
}

func replica(n int64) *redis.DataState { return &redis.DataState{Keys: n} }

func TestHelperOfAnEmptySet(t *testing.T) {
	w := &world{pods: map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(0), "r-2": replica(0)}, priority: map[string]int{}, named: "r-0"}
	assert.Equal(t, limit+helperPause, help(w, 3*time.Minute))
	assert.Equal(t, []string{"promote r-0", "r-1 follows r-0", "r-2 follows r-0", "priority r-0"}, w.log, "no failover: the Sentinels name it already")
}

func TestHelperKeepsTheData(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(7), "r-2": replica(0)},
		priority: map[string]int{"r-1": normalPriority}, named: "r-0",
	}
	help(w, 3*time.Minute)
	assert.Equal(t, []string{"failover", "priority r-0"}, w.log, "Sentinel has a pod with data to choose, nothing else is needed")
	assert.Equal(t, "r-1", w.named)
}

func TestHelperWhenSentinelRefuses(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(7), "r-2": replica(0)},
		priority: map[string]int{"r-1": normalPriority}, named: "r-0", answer: refusal("NOGOODSLAVE No suitable replica to promote"),
	}
	help(w, 3*time.Minute)
	assert.Contains(t, w.log, "promote r-1")
	assert.NotContains(t, w.log, "promote r-0", "an empty pod is never promoted while another has data")
}

func TestHelperWithoutSentinels(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(0), "r-2": replica(7)},
		priority: map[string]int{}, named: "r-0", noSentinel: true,
	}
	assert.Zero(t, help(w, 10*time.Minute), "the Sentinels do not know it yet")
	assert.Equal(t, []string{"priority r-2", "promote r-2", "r-0 follows r-2", "r-1 follows r-2"}, w.log)
	assert.Equal(t, int64(7), w.pods["r-0"].Keys)
}

func TestHelperTellsTheSentinelsLater(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(0), "r-2": replica(7)},
		priority: map[string]int{}, named: "r-0", noSentinel: true,
	}
	w.then = map[time.Duration]func(){5 * time.Minute: func() { w.noSentinel = false }}
	assert.GreaterOrEqual(t, help(w, 10*time.Minute), 5*time.Minute)
	assert.Equal(t, "r-2", w.named)
	assert.Equal(t, []string{"priority r-2", "promote r-2", "r-0 follows r-2", "r-1 follows r-2", "failover", "priority r-0", "priority r-2"}, w.log)
}

func TestHelperLinksAndRepeatsWhenRefused(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(7), "r-2": replica(0)},
		priority: map[string]int{}, named: "r-0", answer: refusal("NOGOODSLAVE No suitable replica to promote"),
	}
	w.then = map[time.Duration]func(){5 * time.Minute: func() {
		assert.Contains(t, w.log, "r-0 follows r-1")
		assert.Contains(t, w.log, "r-2 follows r-1", "linked although the Sentinels refuse")
		w.answer = nil
	}}
	assert.GreaterOrEqual(t, help(w, 10*time.Minute), 5*time.Minute, "it does not end before a majority names the pod")
	assert.Equal(t, "r-1", w.named)
	assert.Equal(t, []string{"priority r-0", "priority r-1"}, w.log[len(w.log)-2:])
}

func TestHelperStartsAgainWhenThePromotedPodIsGone(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(7), "r-2": replica(0)},
		priority: map[string]int{}, named: "r-0", noSentinel: true,
	}
	w.then = map[time.Duration]func(){3 * time.Minute: func() {
		w.pods["r-0"].Linked, w.pods["r-2"].Linked = false, false
		delete(w.pods, "r-1")
	}}
	w.then[4*time.Minute] = func() {
		assert.Equal(t, "r-2 follows r-1", w.log[len(w.log)-1], "a full wait again")
	}
	help(w, 6*time.Minute)
	assert.Contains(t, w.log, "promote r-0", "it has the copy too, and the set does not stay down")
}

func TestOnlyOneSentinelIsAskedForAFailover(t *testing.T) {
	dial := &net.OpError{Op: "dial", Err: errors.New("refused")}
	for _, tt := range []struct {
		answer error
		asked  int
		fails  bool
	}{
		{refusal("NOGOODSLAVE No suitable replica to promote"), 3, true},
		{refusal("INPROG Failover already in progress"), 1, false},
		{context.DeadlineExceeded, 1, false},
		{&net.OpError{Op: "read", Err: errors.New("reset")}, 1, false},
		{dial, 3, true},
	} {
		t.Run(tt.answer.Error(), func(t *testing.T) {
			w := &world{answer: tt.answer}
			set := setFor(fakeNet{})
			set.Client = w
			set.Resolve = func(context.Context, string) ([]string, error) { return []string{"s-0", "s-1", "s-2"}, nil }
			assert.Equal(t, tt.fails, NewHelper(set, 0, 0).failover(context.Background(), func() error { return nil }, nil) != nil)
			assert.Len(t, w.log, tt.asked)
		})
	}
}

func TestHelperNeverMovesAWorkingMaster(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": {Master: true}, "r-1": {Master: true, Keys: 7}, "r-2": replica(7)},
		priority: map[string]int{"r-0": normalPriority}, named: "r-1",
	}
	help(w, 3*time.Minute)
	assert.NotContains(t, w.log, "failover")
	assert.Contains(t, w.log, "r-0 follows r-1", "the empty one steps down")
	assert.Equal(t, int64(7), w.pods["r-1"].Keys)
	assert.True(t, w.pods["r-1"].Master)
}
