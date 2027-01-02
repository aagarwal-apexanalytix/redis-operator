package startguard

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const errNoReplica = refusal("NOGOODSLAVE No suitable replica to promote")

// twoWithData is a set without a master in which two replicas have the same data. The Sentinels refuse a failover
// until r-2 has its link to the new master. From then on r-2 is ahead for them: they read no offset from a master.
func twoWithData() *world {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": {Keys: 7, Offset: 10}, "r-2": {Keys: 7, Offset: 10}},
		priority: map[string]int{"r-1": normalPriority, "r-2": normalPriority}, named: "r-0", answer: errNoReplica,
	}
	w.after = func(command string) {
		if command == "r-2 follows r-1" {
			w.pods["r-2"].Offset, w.answer = 11, nil
		}
	}
	return w
}

func assertNormal(t *testing.T, w *world) {
	t.Helper()
	assert.Equal(t, map[string]int{"r-0": normalPriority, "r-1": normalPriority, "r-2": normalPriority}, w.priority, "%v", w.log)
}

func TestRepeatedRequestKeepsThePromotedPod(t *testing.T) {
	w := twoWithData()
	assert.NotZero(t, help(w, 5*time.Minute), "%v", w.log)
	assert.Contains(t, w.log, "promote r-1")
	assert.Equal(t, "r-1", w.named, "the request of the helper must not move its own new master away: %v", w.log)
	assert.Equal(t, []string{"r-1"}, w.masters())
	assertNormal(t, w)
}

// promotedPod is a set in which the helper just made r-1 the master, and r-2 is ahead.
func promotedPod(late func(sentinel, pod string) bool) (*world, *Helper) {
	w := twoWithData()
	w.after, w.answer = nil, nil
	w.info()
	w.late = late
	w.priority["r-1"] = preferredPriority
	w.info()
	w.lead("r-1")
	w.pods["r-2"].Offset = 11
	h, _ := helperOf(w, 0)
	return w, h
}

func TestSentinelThatWouldChooseAnotherPodIsNotAsked(t *testing.T) {
	w, h := promotedPod(func(sentinel, pod string) bool { return sentinel == "s-0" && pod == "r-1" })
	require.NoError(t, h.announce(context.Background(), "r-1"))
	assert.Equal(t, []string{"s-1"}, w.asked)
	assert.Equal(t, "r-1", w.named)

	w, h = promotedPod(nil)
	w.seen["s-0"]["r-1"] = look{Replica{Host: "r-1." + domain, Priority: normalPriority}, 10}
	require.NoError(t, h.announce(context.Background(), "r-1"))
	assert.Equal(t, []string{"s-1"}, w.asked, "it sees the master, but not the priority")
}

func TestNoRequestWhileThePromotedPodCannotBeChosen(t *testing.T) {
	w, h := promotedPod(func(_, pod string) bool { return pod == "r-1" })
	require.Error(t, h.announce(context.Background(), "r-1"))
	assert.Empty(t, w.asked)
	assert.Equal(t, []string{"r-1"}, w.masters())
}

// Sentinel never chooses a pod with the priority 0. It still shows it for a parked pod that was promoted meanwhile.
func TestNoRequestWhileThePromotedPodIsShownAsParked(t *testing.T) {
	w, h := promotedPod(nil)
	for _, replicas := range w.seen {
		replicas["r-1"] = look{Replica: Replica{Host: "r-1." + domain, Priority: parkedPriority}}
	}
	require.Error(t, h.announce(context.Background(), "r-1"))
	assert.Empty(t, w.asked)
	assert.Equal(t, []string{"r-1"}, w.masters())
}

// The copy of a master without a name stays parked, else Sentinel could choose it instead.
func TestCopyStaysParkedUntilTheMasterIsNamed(t *testing.T) {
	unnamed := func() *world {
		w := &world{
			pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": {Master: true, Keys: 7}},
			priority: map[string]int{"r-0": parkedPriority, "r-1": preferredPriority}, named: "r-2",
		}
		w.follow("r-0", "r-1")
		return w
	}
	w := unnamed()
	w.then = map[time.Duration]func(){time.Minute: func() {
		assert.Equal(t, parkedPriority, w.priority["r-0"])
		w.named = "r-1"
	}}
	assert.GreaterOrEqual(t, help(w, 5*time.Minute), time.Minute)
	assert.Equal(t, normalPriority, w.priority["r-0"])

	w = unnamed()
	help(w, 5*time.Minute)
	assert.Equal(t, normalPriority, w.priority["r-0"], "not for ever: with all pods parked no Sentinel can ever choose one")
	assert.Empty(t, w.asked)
}

func TestSentinelWithTheOldPriorityIsNotAsked(t *testing.T) {
	w := twoWithData()
	w.info()
	w.after, w.answer = nil, nil
	w.late = func(sentinel, pod string) bool { return sentinel == "s-0" && pod == "r-1" }
	h, c := helperOf(w, 0)
	begin := c.now()
	require.NoError(t, h.promote(context.Background(), h.look(context.Background()), "r-1"))
	assert.GreaterOrEqual(t, c.since(begin), seenLimit, "it waits for all of them, but not for ever")
	assert.Equal(t, []string{"s-1"}, w.asked)
	assert.Equal(t, "r-1", w.named)
}

func TestSentinelThatDoesNotReachThePodDoesNotBlock(t *testing.T) {
	w := twoWithData()
	w.info()
	w.seen["s-2"]["r-1"] = look{Replica: Replica{Host: "r-1." + domain, Priority: normalPriority, Down: true}}
	delete(w.seen["s-1"], "r-1")
	w.late = func(sentinel, pod string) bool { return sentinel == "s-2" && pod == "r-1" }
	h, _ := helperOf(w, 0)
	_ = h.promote(context.Background(), h.look(context.Background()), "r-1")
	assert.Equal(t, []string{"r-1"}, w.masters())
}

func TestPreferredPodThatIsNotPromoted(t *testing.T) {
	w := twoWithData()
	h, _ := helperOf(w, 0)
	view := h.look(context.Background())
	w.after = func(command string) { w.failover = command == "priority r-1" }
	require.Error(t, h.promote(context.Background(), view, "r-1"))
	assert.Empty(t, w.masters())
	assert.Equal(t, normalPriority, w.priority["r-1"])
}

// The helper stops after each command. The next one, and what the operator does in between, puts all in order.
func TestPreferredPriorityIsNeverLeft(t *testing.T) {
	type stopped struct{}
	for n := 1; ; n++ {
		w, last := twoWithData(), ""
		link, left := w.after, n
		w.after = func(command string) {
			link(command)
			if left--; left == 0 {
				last = command
				panic(stopped{})
			}
		}
		func() {
			defer func() {
				if r := recover(); r != nil && r != (stopped{}) {
					panic(r)
				}
			}()
			help(w, 9*time.Minute)
		}()
		if last == "" {
			require.Greater(t, n, 6, "%v", w.log)
			return
		}
		t.Run(strconv.Itoa(n)+" "+last, func(t *testing.T) {
			w.after, w.answer = nil, nil
			if masters := w.masters(); len(masters) == 1 { // the operator tells the Sentinels and links the pods
				w.named = masters[0]
				for _, name := range names {
					if name != w.named {
						w.follow(name, w.named)
					}
				}
			}
			help(w, 9*time.Minute)
			assert.Len(t, w.masters(), 1)
			assertNormal(t, w)
		})
	}
}

func TestPriorityStaysWhileAPromotionCanRun(t *testing.T) {
	w, h := promotedPod(nil)
	assert.False(t, h.unprefer(context.Background(), false), "no majority names it")
	assert.Equal(t, preferredPriority, w.priority["r-1"])
	w.named = "r-1"
	assert.True(t, h.unprefer(context.Background(), false))
	assert.Equal(t, normalPriority, w.priority["r-1"])
}

func TestEmptyPodIsNeverPreferred(t *testing.T) {
	for name, w := range map[string]*world{"refused": silentHolder(), "accepted": noMaster()} {
		t.Run(name, func(t *testing.T) {
			w.after = func(string) {
				for _, priority := range w.priority {
					assert.NotEqual(t, preferredPriority, priority)
				}
			}
			help(w, 5*time.Minute)
			assert.Equal(t, []string{"r-0"}, w.masters())
		})
	}
}

func TestStepBackPrefersThePodWithData(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": {Master: true}, "r-1": replica(0), "r-2": replica(7)},
		priority: map[string]int{"r-0": normalPriority, "r-1": normalPriority, "r-2": normalPriority}, named: "r-1",
	}
	w.after = func(command string) {
		if command == "r-0 follows r-2" {
			assert.Equal(t, map[string]int{"r-0": parkedPriority, "r-1": parkedPriority, "r-2": preferredPriority}, w.priority)
		}
	}
	help(w, 5*time.Minute)
	assert.Contains(t, w.log, "r-0 follows r-2")
	assert.Equal(t, []string{"r-2"}, w.masters())
	assert.Equal(t, "r-2", w.named)
	assert.Equal(t, normalPriority, w.priority["r-2"])
}

func TestOtherEmptyPodIsParkedForThePromotion(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": {Offset: 5}},
		priority: map[string]int{"r-1": normalPriority}, named: "r-2",
	}
	w.info()
	assert.NotZero(t, help(w, 5*time.Minute), "%v", w.log)
	assert.Equal(t, []string{"r-0"}, w.masters())
	assert.Equal(t, "r-0", w.named)
	assert.Equal(t, normalPriority, w.priority["r-1"], "it has its copy")
}

func TestParseReplica(t *testing.T) {
	fields := func(flags string) map[string]string {
		return map[string]string{"ip": "r-1", "slave-priority": "1", "role-reported": "master", "flags": flags}
	}
	got, err := parseReplica(fields("slave"))
	require.NoError(t, err)
	assert.Equal(t, Replica{Host: "r-1", Priority: 1, Master: true}, got)
	for _, flags := range []string{"s_down,slave", "slave,o_down", "slave,disconnected"} {
		got, err = parseReplica(fields(flags))
		require.NoError(t, err)
		assert.True(t, got.Down, flags)
	}
	_, err = parseReplica(map[string]string{"ip": "r-1"})
	require.Error(t, err)
}
