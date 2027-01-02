package startguard

import (
	"bytes"
	"context"
	"log"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// silentHolder is a set whose pod with the data, r-2, is silent. The Sentinels name it and refuse a failover.
func silentHolder() *world {
	return &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(0)},
		priority: map[string]int{"r-2": normalPriority}, named: "r-2", answer: refusal("NOGOODSLAVE No suitable replica to promote"),
	}
}

func (w *world) back(master bool) {
	w.pods["r-2"] = &redis.DataState{Keys: 7, Offset: 90, Master: master}
	w.answer = nil
}

// changing is a refusal during which the set changes.
type changing struct {
	refusal
	change func()
}

func (c changing) Error() string { c.change(); return c.refusal.Error() }

func (w *world) masters() (found []string) {
	for _, name := range names {
		if pod := w.pods[name]; pod != nil && pod.Master {
			found = append(found, name)
		}
	}
	return found
}

func assertDataWon(t *testing.T, w *world) {
	t.Helper()
	assert.Equal(t, []string{"r-2"}, w.masters(), "%v", w.log)
	assert.Equal(t, int64(7), w.pods["r-2"].Keys)
	assert.NotContains(t, w.log, "r-2 follows r-0")
	assert.NotContains(t, w.log, "r-2 follows r-1")
	assert.Equal(t, "r-2", w.named)
}

func TestDataIsBackDuringTheSwitch(t *testing.T) {
	const promoted = "promote r-0"
	for _, tt := range []struct {
		name  string
		setup func(w *world)
	}{
		{"between the promotion and the announcement", func(w *world) {
			w.after = func(command string) {
				if command == promoted {
					w.back(false)
				}
			}
		}},
		{"between a refused and the next announcement", func(w *world) {
			w.then = map[time.Duration]func(){3 * time.Minute: func() { w.back(false) }}
		}},
		{"the Sentinels cannot choose it yet", func(w *world) {
			w.then = map[time.Duration]func(){3 * time.Minute: func() { w.back(false); w.unseen = "r-2" }, 5 * time.Minute: func() { w.unseen = "" }}
		}},
		{"as a master that is not named", func(w *world) {
			w.named = "r-1"
			w.then = map[time.Duration]func(){3 * time.Minute: func() { w.back(true) }}
			w.after = func(command string) {
				if command == "promote r-1" {
					w.named = "r-2" // the Sentinels do not take it
				}
			}
		}},
		{"loading at first", func(w *world) {
			w.then = map[time.Duration]func(){
				3 * time.Minute: func() { w.pods["r-2"] = &redis.DataState{Busy: true}; w.answer = nil; w.log = nil },
				4 * time.Minute: func() {
					assert.NotContains(t, w.log, "failover", "it can have data in a moment")
					w.back(false)
				},
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w := silentHolder()
			tt.setup(w)
			help(w, 9*time.Minute)
			assertDataWon(t, w)
		})
	}
}

func TestDataIsBackBetweenTwoSentinels(t *testing.T) {
	w := silentHolder()
	asked := 0
	w.after = func(command string) {
		if command == "failover" {
			asked++
		}
	}
	w.answer = changing{"NOGOODSLAVE", func() { w.back(false) }}
	help(w, 9*time.Minute)
	assert.Equal(t, 1, asked, "the next one is not asked: %v", w.log)
	assertDataWon(t, w)
}

func TestDataIsBackBeforeThePromotion(t *testing.T) {
	w := silentHolder()
	h, _ := helperOf(w, 0)
	view := h.look(context.Background())
	w.back(false)
	require.Error(t, h.promote(context.Background(), view, "r-0"))
	assert.Empty(t, w.masters())
	assert.Equal(t, parkedPriority, w.priority["r-0"], "Sentinel must not choose the empty pod")
}

func TestMasterWithKeysOfItsOwnStays(t *testing.T) {
	w := silentHolder()
	w.then = map[time.Duration]func(){3 * time.Minute: func() {
		w.pods["r-0"].Keys = 1
		w.back(false)
		w.unseen = "r-2"
		w.log = nil
	}}
	help(w, 9*time.Minute)
	assert.Equal(t, []string{"r-0"}, w.masters())
	assert.Equal(t, "r-0", w.named)
	assert.Contains(t, w.log, "failover")
	assert.NotContains(t, w.log, "r-2 follows r-0", "the helper itself does not overwrite more data")
}

func TestPodThatBecameAMasterIsNotLinked(t *testing.T) {
	w := silentHolder()
	done := false
	w.answer = changing{"NOGOODSLAVE", func() {
		if !done {
			done = true
			w.pods["r-1"].Master, w.pods["r-1"].Keys = true, 5
		}
	}}
	help(w, 5*time.Minute)
	assert.NotContains(t, w.log, "r-1 follows r-0")
	assert.Equal(t, int64(5), w.pods["r-1"].Keys)
}

func TestAlarmWhileTheSentinelsDoNotNameTheMaster(t *testing.T) {
	var text bytes.Buffer
	log.SetOutput(&text)
	defer log.SetOutput(os.Stderr)
	help(silentHolder(), 5*time.Minute)
	assert.Contains(t, text.String(), "ALARM: the Sentinels do not name the master r-0")
}

// stopAfter runs the helper of r-0 until it sent n commands after r-2 was back, and returns the last one.
func stopAfter(w *world, n int) (last string) {
	type stopped struct{}
	isBack := false
	w.then = map[time.Duration]func(){3 * time.Minute: func() { isBack = true; w.back(false) }}
	w.after = func(command string) {
		if isBack {
			if n--; n == 0 {
				last = command
				panic(stopped{})
			}
		}
	}
	defer func() {
		w.after, w.then = nil, nil
		if r := recover(); r != nil && r != (stopped{}) {
			panic(r)
		}
	}()
	help(w, 9*time.Minute)
	return ""
}

func TestStepBackCanStopAnywhere(t *testing.T) {
	for _, number := range []int{0, 1} {
		var steps []string
		for n := 1; ; n++ {
			w := silentHolder()
			last := stopAfter(w, n)
			if last == "" {
				break
			}
			steps = append(steps, last)
			t.Run(strconv.Itoa(n)+" "+last+", then the helper of r-"+strconv.Itoa(number), func(t *testing.T) {
				assert.LessOrEqual(t, len(w.masters()), 1, "never two masters")
				assert.Equal(t, int64(7), w.pods["r-2"].Keys)
				helpAs(w, number, 9*time.Minute)
				assertDataWon(t, w)
			})
		}
		at := func(command string) int { return slices.Index(steps, command) }
		require.Positive(t, at("r-0 follows r-2"), "%v", steps)
		assert.Less(t, at("priority r-2"), at("r-0 follows r-2"))
		assert.Less(t, at("r-0 follows r-2"), at("promote r-2"))
		assert.Less(t, at("promote r-2"), at("r-1 follows r-2"))
	}
}

func TestSetChangesDuringTheStepBack(t *testing.T) {
	during := func(at string, change func(w *world)) *world {
		w := silentHolder()
		w.then = map[time.Duration]func(){3 * time.Minute: func() { w.back(false); w.log = nil }}
		w.after = func(command string) {
			if command == at {
				w.after = nil
				change(w)
			}
		}
		return w
	}
	t.Run("a failover starts", func(t *testing.T) {
		w := during("priority r-2", func(w *world) {
			w.failover = true
			w.then = map[time.Duration]func(){4 * time.Minute: func() {
				assert.NotContains(t, w.log, "r-0 follows r-2", "it waits")
				w.failover = false
			}}
		})
		help(w, 9*time.Minute)
		assertDataWon(t, w)
	})
	t.Run("the empty master gets a key", func(t *testing.T) {
		w := during("priority r-2", func(w *world) { w.pods["r-0"].Keys = 1; w.unseen = "r-2" })
		help(w, 9*time.Minute)
		assert.NotContains(t, w.log, "r-0 follows r-2")
		assert.Equal(t, []string{"r-0"}, w.masters())
	})
	t.Run("the pod with the data is silent again", func(t *testing.T) {
		w := during("r-0 follows r-2", func(w *world) {
			delete(w.pods, "r-2")
			w.pods["r-0"].Keys, w.pods["r-0"].Linked = 0, false
			w.then = map[time.Duration]func(){4*time.Minute + 50*time.Second: func() {
				assert.Empty(t, w.masters(), "the normal wait counts")
			}}
		})
		help(w, 9*time.Minute)
		assert.Equal(t, []string{"r-0"}, w.masters(), "the set does not stay down")
	})
}

func TestCovers(t *testing.T) {
	one := &Peer{Keys: 5, Offset: 10, IDs: []string{"a"}}
	assert.True(t, one.covers(&Peer{}))
	assert.True(t, one.covers(&Peer{Keys: 9, Offset: 9, IDs: []string{"a"}}), "an older copy")
	assert.False(t, one.covers(&Peer{Keys: 1, Offset: 11, IDs: []string{"a"}}))
	assert.False(t, one.covers(&Peer{Keys: 6, IDs: []string{"b"}}))
	assert.False(t, (&Peer{}).covers(&Peer{Keys: 1}))
}
