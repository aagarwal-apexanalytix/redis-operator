package startguard

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ownRedis says what is wrong between a helper and the Redis beside it.
type ownRedis struct {
	hangs bool // it looks for its master without DNS: 5 s without an answer, then 1 s with
	dead  bool // it never answers
}

var errOwn = errors.New("the own Redis does not answer")

// fromPod is the world as the helper of one pod reaches it.
type fromPod struct {
	*world
	self  string
	clock *clock
	began time.Time
}

func (f fromPod) reach(to redis.ConnectionInfo) (redis.ConnectionInfo, error) {
	if to.Host != f.self+"."+domain {
		if f.noDNS {
			return to, errOwn
		}
		return to, nil
	}
	return to, f.wait(to.ReadTimeout)
}

// wait is a question to the own Redis, after one second for the look at the others. 3 s is the default of the client.
func (f fromPod) wait(most time.Duration) error {
	if pod := f.pods[f.self]; !f.own.dead && (!f.own.hangs || pod == nil || pod.Master || pod.Linked) {
		return nil
	}
	if most == 0 {
		most = 3 * time.Second
	}
	f.clock.sleep(context.Background(), time.Second)
	left := 5*time.Second - f.clock.since(f.began)%(6*time.Second)
	if f.own.dead || left > most {
		f.clock.sleep(context.Background(), most)
		return errOwn
	}
	f.clock.sleep(context.Background(), max(left, 0))
	return nil
}

func (f fromPod) Connect(info *redis.ConnectionInfo) redis.Service {
	to, err := f.reach(*info)
	if err != nil {
		return noService{}
	}
	return f.world.Connect(&to)
}

type noService struct{ redis.Service }

func (noService) DataState(context.Context) (redis.DataState, error) {
	return redis.DataState{}, errOwn
}

func (noService) StopReplication(context.Context) error { return errOwn }

func (f fromPod) SetPriority(ctx context.Context, to redis.ConnectionInfo, priority int) error {
	to, err := f.reach(to)
	if err != nil {
		return err
	}
	return f.world.SetPriority(ctx, to, priority)
}

func (f fromPod) Follow(ctx context.Context, to redis.ConnectionInfo, host, port string) error {
	to, err := f.reach(to)
	if err != nil {
		return err
	}
	return f.world.Follow(ctx, to, host, port)
}

func (f fromPod) Priority(ctx context.Context, from redis.ConnectionInfo) (int, error) {
	from, err := f.reach(from)
	if err != nil {
		return 0, err
	}
	return f.world.Priority(ctx, from)
}

func logged(t *testing.T) *bytes.Buffer {
	t.Helper()
	text := &bytes.Buffer{}
	log.SetOutput(text)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return text
}

func TestOwnRedisHangsInStepWithTheHelper(t *testing.T) {
	text, w := logged(t), slowCopy(0)
	w.cutOff("r-0")
	w.own = ownRedis{hangs: true}
	w.then = map[time.Duration]func(){
		50 * time.Second:               func() { assert.NotContains(t, text.String(), "ALARM") },
		90 * time.Second:               func() { assert.Contains(t, text.String(), "ALARM: "+seesNobody) },
		9*time.Minute + 50*time.Second: func() { assert.Empty(t, w.log) },
	}
	help(w, 11*time.Minute)
	assert.Equal(t, []string{"r-0"}, w.masters(), "it does not stay parked for ever")
	assert.Empty(t, w.then)
}

func TestOwnRedisNeverAnswers(t *testing.T) {
	const alarm = "ALARM: the Redis of this pod does not answer"
	text, w := logged(t), slowCopy(0)
	w.cutOff("r-0")
	w.own = ownRedis{dead: true}
	w.then = map[time.Duration]func(){
		50 * time.Second: func() { assert.NotContains(t, text.String(), "ALARM") },
		90 * time.Second: func() { assert.Contains(t, text.String(), alarm) },
	}
	help(w, 9*time.Minute)
	assert.Equal(t, 1, bytes.Count(text.Bytes(), []byte(alarm)))
	help(w, 15*time.Minute)
	assert.Empty(t, w.log, "nothing is promoted")
}

func TestDNSComesBack(t *testing.T) {
	text, w := logged(t), slowCopy(0)
	back := w.cutOff("r-0")
	w.own = ownRedis{hangs: true}
	w.then = map[time.Duration]func(){5 * time.Minute: func() {
		back()
		w.own = ownRedis{}
		w.follow("r-0", "r-2")
	}}
	done := help(w, 11*time.Minute)
	assert.GreaterOrEqual(t, done, 5*time.Minute)
	assert.Less(t, done, 5*time.Minute+30*time.Second)
	assert.Equal(t, []string{"r-2"}, w.masters())
	assert.Equal(t, normalPriority, w.priority["r-0"], "it has its copy, Sentinel may pick it")
	assert.Contains(t, text.String(), "no alarm any more")
}

// together runs the helpers of all pods, each with its own clock, until the time. It tells which ones are done.
type together struct {
	helpers []*Helper
	clocks  []*clock
	done    []bool
}

func allOf(w *world) *together {
	all := &together{done: make([]bool, len(names))}
	for number := range names {
		h, c := helperOf(w, number)
		all.helpers, all.clocks = append(all.helpers, h), append(all.clocks, c)
	}
	return all
}

func (a *together) until(at time.Duration) {
	for {
		next := -1
		for i, c := range a.clocks {
			if !a.done[i] && (next < 0 || c.now().Before(a.clocks[next].now())) {
				next = i
			}
		}
		if next < 0 || a.clocks[next].since(newClock().now()) >= at {
			return
		}
		a.done[next] = a.helpers[next].once(context.Background())
		a.clocks[next].sleep(context.Background(), helperPause)
	}
}

func TestWholeSetWithoutDNS(t *testing.T) {
	for name, written := range map[string]int64{"nobody writes": 0, "clients write to one that is not named": 3} {
		t.Run(name, func(t *testing.T) {
			text := logged(t)
			w := &world{
				pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(0), "r-2": replica(0)},
				priority: map[string]int{}, named: "r-0", noSentinel: true, noDNS: true, own: ownRedis{hangs: true},
			}
			all := allOf(w)
			all.until(9*time.Minute + 50*time.Second)
			assert.Empty(t, w.log)
			assert.Equal(t, 3, bytes.Count(text.Bytes(), []byte("ALARM: "+seesNobody)), "each pod says it")
			all.until(12 * time.Minute)
			assert.Equal(t, names, w.masters(), "the rule for a pod that is cut off")

			w.noDNS, w.noSentinel, w.own = false, false, ownRedis{}
			w.pods["r-1"].Keys = written
			all.until(12*time.Minute + 30*time.Second)
			for _, pod := range names[1:] { // a Sentinel makes each master that it does not name a replica
				w.follow(pod, "r-0")
			}
			all.until(20 * time.Minute)
			assert.Equal(t, []string{"r-0"}, w.masters())
			assert.Equal(t, "r-0", w.named)
			assert.NotContains(t, w.log, "failover", "the master is not moved: %v", w.log)
			promoted := slices.DeleteFunc(slices.Clone(w.log), func(did string) bool { return !bytes.HasPrefix([]byte(did), []byte("promote ")) })
			assert.Len(t, promoted, 3, "no change again and again")
			assert.Equal(t, []bool{true, true, true}, all.done)
			assert.Equal(t, map[string]int{"r-0": normalPriority, "r-1": normalPriority, "r-2": normalPriority}, w.priority)
		})
	}
}

func TestOnlyTheOwnPodHasTheLongLimit(t *testing.T) {
	set := setFor(fakeNet{})
	set.Number = 1
	own, other := set.at("r-1"), set.at("r-0")
	assert.Equal(t, redis.ConnectionInfo{Host: "r-1." + domain, Port: "6379", ReadTimeout: ownLimit}, own)
	assert.Equal(t, redis.ConnectionInfo{Host: "r-0." + domain, Port: "6379"}, other)
	assert.Equal(t, ownLimit, options(own).ReadTimeout)
	assert.Equal(t, 2*time.Second, options(other).ReadTimeout)
	set.Number = -1
	assert.Zero(t, set.at("r-1").ReadTimeout, "the operator is no pod of the set")
}

func TestOneLookIsNoGap(t *testing.T) {
	assert.Greater(t, ownLimit, 5*time.Second, "longer than Redis hangs without DNS")
	assert.Less(t, ownLimit+askLimit+helperPause+pauseSpread, gapLimit)
}

func TestPausesDiffer(t *testing.T) {
	seen := map[time.Duration]bool{}
	for range 100 {
		pause := nextPause()
		assert.GreaterOrEqual(t, pause, helperPause)
		assert.Less(t, pause, helperPause+pauseSpread)
		seen[pause] = true
	}
	assert.Greater(t, len(seen), 50)
}

func TestEachLookupOfANameHasALimit(t *testing.T) {
	set := setFor(fakeNet{})
	set.Resolve = func(ctx context.Context, _ string) ([]string, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	h := NewHelper(set, 0, 0)
	for name, ask := range map[string]func(context.Context){
		"of the Sentinels": func(ctx context.Context) {
			assert.Error(t, h.eachSentinel(ctx, func(redis.ConnectionInfo) error { return nil }))
		},
		"of a pod":  func(ctx context.Context) { assert.False(t, set.isPod(ctx, "r-1", "10.0.0.11")) },
		"in a look": func(ctx context.Context) { assert.True(t, set.Look(ctx).blind()) },
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			begin := time.Now()
			ask(ctx)
			assert.Less(t, time.Since(begin), 3*time.Second)
		})
	}
}

func TestAlarmIsRepeatedAndEnds(t *testing.T) {
	text := logged(t)
	h, c := helperOf(slowCopy(0), 0)
	lines := func() int { return bytes.Count(text.Bytes(), []byte("\n")) }
	h.report("")
	assert.Zero(t, lines())
	h.report("x")
	c.sleep(context.Background(), alarmAgain-time.Second)
	h.report("x")
	assert.Equal(t, 1, lines())
	c.sleep(context.Background(), time.Second)
	h.report("x")
	assert.Equal(t, 2, bytes.Count(text.Bytes(), []byte("ALARM: x")))
	h.report("")
	h.report("")
	assert.Equal(t, 3, lines())
	assert.Contains(t, text.String(), "no alarm any more, the last one was: x")
}

func TestHelperSaysWhyItDoesNotEnd(t *testing.T) {
	const why = "ALARM: the priority of a pod cannot be put back yet"
	text, w := logged(t), slowCopy(0)
	w.follow("r-0", "r-2")
	h, c := helperOf(w, 0)
	h.parked = []string{"r-1"}
	rounds := func(most time.Duration) bool {
		for end := c.now().Add(most); c.now().Before(end); c.sleep(context.Background(), helperPause) {
			if h.once(context.Background()) {
				return true
			}
		}
		return false
	}
	assert.False(t, rounds(50*time.Second))
	assert.NotContains(t, text.String(), "ALARM")
	assert.False(t, rounds(20*time.Second))
	assert.Equal(t, 1, bytes.Count(text.Bytes(), []byte(why)))
	w.follow("r-1", "r-2")
	assert.True(t, rounds(10*time.Second))
	assert.Contains(t, text.String(), "no alarm any more")
}

func TestPodWithAFileNeedsNoGuard(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "dump.rdb"), []byte("x"), 0o600))
	_, err := Prepare(context.Background(), filepath.Join(dir, "redis.conf"), dir)
	assert.ErrorIs(t, err, ErrNotEmpty)
}

func TestOperatorSaysThatNoNameIsFound(t *testing.T) {
	w := &world{pods: map[string]*redis.DataState{}, priority: map[string]int{}, noSentinel: true}
	h, _ := helperOf(w, -1)
	assert.ErrorContains(t, h.LeadEmptySet(context.Background(), nil), "no pod of the set is found by its name")
}
