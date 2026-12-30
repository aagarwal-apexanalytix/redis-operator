package startguard

import (
	"bytes"
	"context"
	"log"
	"os"
	"testing"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
)

// cutOff leaves only the pod of the helper, until back is called.
func (w *world) cutOff(self string) (back func()) {
	pods, noSentinel := w.pods, w.noSentinel
	w.pods, w.noSentinel = map[string]*redis.DataState{self: pods[self]}, true
	return func() {
		for name, pod := range pods {
			w.pods[name] = pod
		}
		w.noSentinel = noSentinel
	}
}

// noMaster is a set that lost the only pod with data. The Sentinels accept each choice.
func noMaster() *world {
	w := silentHolder()
	w.answer = nil
	return w
}

func assertDone(t *testing.T, w *world, done, from time.Duration) {
	t.Helper()
	assert.GreaterOrEqual(t, done, from, "%v", w.log)
	assert.Less(t, done, from+20*time.Second)
	assert.Equal(t, []string{"r-0"}, w.masters())
}

func TestLongGapStartsTheWaitAgain(t *testing.T) {
	run := func(masterIsBack bool, most time.Duration) (*world, time.Duration) {
		w, back := slowCopy(0), func() {}
		master := w.pods["r-2"]
		w.then = map[time.Duration]func(){
			time.Minute:                    func() { back = w.cutOff("r-0") },
			3*time.Minute + 10*time.Second: func() { back(); delete(w.pods, "r-2") },
		}
		if masterIsBack {
			w.then[3*time.Minute+16*time.Second] = func() { w.pods["r-2"] = master }
		}
		return w, help(w, most)
	}
	t.Run("the master answers a little later", func(t *testing.T) {
		w, _ := run(true, 6*time.Minute)
		assert.Empty(t, w.log)
	})
	t.Run("the master stays away", func(t *testing.T) {
		w, done := run(false, 6*time.Minute)
		assertDone(t, w, done, 5*time.Minute+10*time.Second)
	})
}

func TestShortGapDoesNotCount(t *testing.T) {
	w, back := noMaster(), func() {}
	w.then = map[time.Duration]func(){
		time.Minute:                 func() { back = w.cutOff("r-0") },
		time.Minute + 2*time.Second: func() { back() },
	}
	assertDone(t, w, help(w, 5*time.Minute), limit+4*time.Second)
}

func TestNoActionRightAfterAGap(t *testing.T) {
	w, back := noMaster(), func() {}
	w.then = map[time.Duration]func(){
		limit - 2*time.Second: func() { back = w.cutOff("r-0") },
		limit:                 func() { back() },
	}
	assertDone(t, w, help(w, 5*time.Minute), limit+8*time.Second)
}

func TestAllDropOutDuringThePromotion(t *testing.T) {
	t.Run("of the own pod", func(t *testing.T) {
		w := noMaster()
		w.after = func(command string) {
			if command == "priority r-0" {
				w.after = nil
				w.cutOff("r-0")
			}
		}
		help(w, 4*time.Minute)
		assert.Empty(t, w.masters(), "%v", w.log)
		assert.Equal(t, parkedPriority, w.priority["r-0"])
	})
	t.Run("of another pod", func(t *testing.T) {
		w, back := noMaster(), func() {}
		w.pods["r-2"], w.named = replica(0), "r-1"
		delete(w.pods, "r-1")
		w.after = func(command string) {
			if command == "priority r-0" {
				w.after = nil
				back = w.cutOff("r-2")
			}
		}
		w.then = map[time.Duration]func(){4 * time.Minute: func() {
			assert.Equal(t, normalPriority, w.priority["r-0"], "it cannot be reached")
			back()
		}}
		helpAs(w, 2, 5*time.Minute)
		assert.Empty(t, w.masters(), "%v", w.log)
		assert.Equal(t, parkedPriority, w.priority["r-0"])
	})
}

func TestFrozenNodeIsNotAlone(t *testing.T) {
	w := slowCopy(0)
	h, c := helperOf(w, 0)
	looks := func(n int) {
		for range n {
			h.once(context.Background())
			c.sleep(context.Background(), helperPause)
		}
	}
	looks(30)
	c.sleep(context.Background(), 11*time.Minute)
	back := w.cutOff("r-0")
	looks(3)
	back()
	looks(3)
	assert.Empty(t, w.log)
}

func TestFlappingNetwork(t *testing.T) {
	var text bytes.Buffer
	log.SetOutput(&text)
	defer log.SetOutput(os.Stderr)
	w, back := noMaster(), func() {}
	w.then = map[time.Duration]func(){}
	for minute := range 10 {
		at := time.Duration(minute) * time.Minute
		w.then[at+40*time.Second] = func() { back = w.cutOff("r-0") }
		w.then[at+time.Minute] = func() { back() }
	}
	assertDone(t, w, help(w, 15*time.Minute), 10*time.Minute+limit)
	assert.Contains(t, text.String(), "ALARM: the set has no master")
}

func TestGapAfterThePromotionOfAnotherPod(t *testing.T) {
	w, back := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(7), "r-2": replica(0)},
		priority: map[string]int{}, named: "r-0", answer: refusal("NOGOODSLAVE No suitable replica to promote"),
	}, func() {}
	w.then = map[time.Duration]func(){
		3 * time.Minute: func() {
			assert.Equal(t, []string{"r-1"}, w.masters())
			w.pods["r-0"].Linked, w.log = false, nil
			back = w.cutOff("r-0")
		},
		5*time.Minute + 10*time.Second: func() { back(); delete(w.pods, "r-1") },
	}
	assertDone(t, w, help(w, 9*time.Minute), 5*time.Minute+10*time.Second+limit)
}
