package startguard

import (
	"context"
	"errors"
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
	refuses    bool
	log        []string
}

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
	if s.w.refuses {
		return errors.New("NOGOODSLAVE")
	}
	for _, name := range names {
		if pod := s.w.pods[name]; pod != nil && s.w.priority[name] > 0 && name != s.w.named {
			pod.Master, s.w.named = true, name
			return nil
		}
	}
	return errors.New("NOGOODSLAVE")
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
		priority: map[string]int{"r-1": normalPriority}, named: "r-0", refuses: true,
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
	assert.NotZero(t, help(w, 3*time.Minute))
	assert.Equal(t, []string{"priority r-2", "promote r-2", "r-0 follows r-2", "r-1 follows r-2", "priority r-0"}, w.log)
	assert.Equal(t, int64(7), w.pods["r-0"].Keys)
}

func TestHelperNeverMovesAWorkingMaster(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": {Master: true}, "r-1": {Master: true, Keys: 7}, "r-2": replica(7)},
		priority: map[string]int{"r-0": normalPriority}, named: "r-1",
	}
	assert.Zero(t, help(w, 3*time.Minute))
	assert.Empty(t, w.log)
}
