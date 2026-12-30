package startguard

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
)

// world is a set of three pods with three Sentinels that agree. All of it changes by the commands of the helper only.
type world struct {
	pods       map[string]*redis.DataState
	priority   map[string]int
	named      string
	noSentinel bool
	answer     error // what the Sentinels say to a failover, nil when they do it
	log        []string
	then       map[time.Duration]func() // what happens at a time after the start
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
	return says(s.w.named + "." + domain), nil
}

func (s worldServer) StopReplication(context.Context) error {
	s.w.log = append(s.w.log, "promote "+podOf(s.host))
	s.w.pods[podOf(s.host)].Master = true
	return nil
}

// SentinelFailover moves to the master that the helper made, else to the replica with the best priority and data.
func (s worldServer) SentinelFailover(context.Context, string) error {
	s.w.log = append(s.w.log, "failover")
	if s.w.answer != nil {
		return s.w.answer
	}
	for _, name := range names {
		if pod := s.w.pods[name]; pod != nil && s.w.priority[name] > 0 && name != s.w.named {
			pod.Master, s.w.named = true, name
			return nil
		}
	}
	return refusal("NOGOODSLAVE")
}

func (w *world) SetPriority(_ context.Context, to redis.ConnectionInfo, priority int) error {
	w.log = append(w.log, "priority "+podOf(to.Host))
	w.priority[podOf(to.Host)] = priority
	return nil
}

func (w *world) Follow(_ context.Context, to redis.ConnectionInfo, host, _ string) error {
	w.log = append(w.log, podOf(to.Host)+" follows "+podOf(host))
	pod := w.pods[podOf(to.Host)]
	pod.Master, pod.Linked, pod.Keys = false, true, w.pods[podOf(host)].Keys
	return nil
}

func (w *world) SeenPriority(_ context.Context, _ redis.ConnectionInfo, _ string, is func(string) bool) (int, error) {
	for name, priority := range w.priority {
		if is(name + "." + domain) {
			return priority, nil
		}
	}
	return 0, errors.New("unknown")
}

// help runs the helper of r-0 for at most the given time and returns when it was done, 0 when it was not.
func help(w *world, most time.Duration) time.Duration {
	c := newClock()
	begin := c.now()
	set := setFor(fakeNet{})
	set.Client = w
	set.Resolve = func(_ context.Context, host string) ([]string, error) {
		if host == "sentinels" && !w.noSentinel {
			return []string{"s-0", "s-1", "s-2"}, nil
		}
		return nil, errors.New("unknown")
	}
	h := NewHelper(set, 5*time.Second, 30*time.Second)
	h.Server, h.now, h.sleep, h.since = w, c.now, c.sleep, begin
	for c.since(begin) <= most {
		for at, change := range w.then {
			if c.since(begin) >= at {
				change()
				delete(w.then, at)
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
	assert.Equal(t, []string{"failover"}, w.log, "Sentinel has a pod with data to choose, nothing else is needed")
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
	assert.Equal(t, []string{"priority r-2", "promote r-2", "r-0 follows r-2", "r-1 follows r-2", "failover", "priority r-0"}, w.log)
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
	assert.Equal(t, "priority r-0", w.log[len(w.log)-1])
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
	assert.Contains(t, w.log, "promote r-2", "it has the copy, and the set does not stay down")
}

func TestLeftOver(t *testing.T) {
	view := &View{Self: "r-0", Peers: []Peer{
		{Name: "r-1", Answered: true, Master: true, Keys: 1},
		{Name: "r-2", Answered: true},
		{Name: "r-3", Answered: true, Keys: 5},
		{Name: "r-4", Answered: true, Linked: true},
		{Name: "r-5"},
	}}
	assert.Equal(t, []string{"r-0", "r-2"}, view.leftOver(replica(0), "r-1"), "never a pod with data or one that has its link")
	assert.Empty(t, view.leftOver(&redis.DataState{Master: true}, "r-0"), "r-1 is a master too")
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
			assert.Equal(t, tt.fails, NewHelper(set, 0, 0).failover(context.Background()) != nil)
			assert.Len(t, w.log, tt.asked)
		})
	}
}

func TestHelperNeverMovesAWorkingMaster(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": {Master: true}, "r-1": {Master: true, Keys: 7}, "r-2": replica(7)},
		priority: map[string]int{"r-0": normalPriority}, named: "r-1",
	}
	assert.Zero(t, help(w, 3*time.Minute))
	assert.Empty(t, w.log)
}
