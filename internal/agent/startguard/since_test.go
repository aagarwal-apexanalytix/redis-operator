package startguard

import (
	"testing"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
)

// slowCopy is a set with a working master, r-2. The pod of the helper has no full copy for the whole test.
func slowCopy(keysOfOther int64) *world {
	return &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(keysOfOther), "r-2": {Master: true, Keys: 7}},
		priority: map[string]int{"r-2": normalPriority}, named: "r-2",
	}
}

func TestWaitCountsFromTheLossOfTheMaster(t *testing.T) {
	w := slowCopy(0)
	w.then = map[time.Duration]func(){5 * time.Minute: func() { delete(w.pods, "r-2") }}
	done := help(w, 5*time.Minute+limit+30*time.Second)
	assert.GreaterOrEqual(t, done, 5*time.Minute+limit-5*time.Second, "%v", w.log)
	assert.Equal(t, []string{"r-0"}, w.masters(), "the set does not stay down")
}

func TestSlowMasterIsNotFailedOver(t *testing.T) {
	w := slowCopy(7)
	w.priority["r-1"] = normalPriority
	master := w.pods["r-2"]
	w.then = map[time.Duration]func(){
		5 * time.Minute:               func() { delete(w.pods, "r-2") },
		5*time.Minute + 3*time.Second: func() { w.pods["r-2"] = master },
	}
	help(w, 6*time.Minute)
	assert.Empty(t, w.log)
}

// The helper of r-1 runs beside the one that takes the empty master r-0 back. The Sentinels still know the normal
// priority of r-0, so a failover would choose it again.
func TestOtherHelperWaitsDuringTheStepBack(t *testing.T) {
	w := silentHolder()
	w.answer = nil
	w.pods["r-0"].Master, w.priority["r-0"] = true, normalPriority
	w.then = map[time.Duration]func(){
		5 * time.Minute:               func() { w.back(false); w.follow("r-0", "r-2") },
		5*time.Minute + 8*time.Second: func() { w.lead("r-2") },
	}
	helpAs(w, 1, 6*time.Minute)
	assert.NotContains(t, w.log, "failover")
	assert.Equal(t, []string{"r-2"}, w.masters())
	assert.Equal(t, int64(7), w.pods["r-2"].Keys)
}

func TestShortCutOffIsNotTenMinutesAlone(t *testing.T) {
	w := slowCopy(0)
	other, master := w.pods["r-1"], w.pods["r-2"]
	w.then = map[time.Duration]func(){
		15 * time.Minute:               func() { w.pods = map[string]*redis.DataState{"r-0": w.pods["r-0"]}; w.noSentinel = true },
		15*time.Minute + 5*time.Second: func() { w.pods["r-1"], w.pods["r-2"], w.noSentinel = other, master, false },
	}
	help(w, 16*time.Minute)
	assert.Empty(t, w.log)
	assert.Equal(t, []string{"r-2"}, w.masters())
}

func TestTenMinutesAloneCountFromTheLastAnswer(t *testing.T) {
	w := slowCopy(0)
	w.then = map[time.Duration]func(){
		15 * time.Minute:                func() { w.pods = map[string]*redis.DataState{"r-0": w.pods["r-0"]}; w.noSentinel = true },
		24*time.Minute + 50*time.Second: func() { assert.Empty(t, w.masters(), "%v", w.log) },
	}
	help(w, 25*time.Minute+10*time.Second)
	assert.Equal(t, []string{"r-0"}, w.masters())
}

// The pod that this helper promoted is gone, another one is the master since and does not answer for some seconds.
func TestWaitCountsFromTheLossOfAnotherMaster(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(7), "r-2": replica(0)},
		priority: map[string]int{}, named: "r-0", answer: refusal("NOGOODSLAVE No suitable replica to promote"),
	}
	master := &redis.DataState{Master: true, Keys: 7}
	w.then = map[time.Duration]func(){
		3 * time.Minute: func() {
			assert.Equal(t, []string{"r-1"}, w.masters())
			w.pods, w.log = map[string]*redis.DataState{"r-0": replica(0), "r-2": master}, nil
			w.named = "r-2"
		},
		4*time.Minute + 50*time.Second: func() { delete(w.pods, "r-2") },
		5*time.Minute + 10*time.Second: func() { w.pods["r-2"] = master },
	}
	help(w, 6*time.Minute)
	assert.Empty(t, w.log)
}
