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

// onlySentinels is a set whose master r-2 has the data and answers the Sentinels, but no other pod.
func onlySentinels(keysOfOther int64) *world {
	w := noMaster()
	w.pods["r-1"], w.priority["r-1"], w.up = replica(keysOfOther), normalPriority, 3
	return w
}

func TestMasterThatOnlyTheSentinelsReach(t *testing.T) {
	for name, tt := range map[string]struct {
		keys int64
		up   int
	}{
		"another pod has a copy":                           {7, 3},
		"the other pods are empty":                         {0, 3},
		"one of three Sentinels sees it down, with a copy": {7, 2},
		"one of three Sentinels sees it down, all empty":   {0, 2},
	} {
		t.Run(name, func(t *testing.T) {
			var text bytes.Buffer
			log.SetOutput(&text)
			defer log.SetOutput(os.Stderr)
			w := onlySentinels(tt.keys)
			w.up = tt.up
			help(w, 15*time.Minute)
			assert.Empty(t, w.log)
			assert.Contains(t, text.String(), "ALARM: the Sentinels reach the master r-2 but this pod does not")
		})
	}
}

func TestOneSentinelThatReachesTheMasterIsNoMajority(t *testing.T) {
	w := onlySentinels(0)
	w.up = 1
	assertDone(t, w, help(w, 5*time.Minute), limit)
}

func TestWaitCountsFromTheLastSignOfTheSentinels(t *testing.T) {
	w := onlySentinels(0)
	w.then = map[time.Duration]func(){5 * time.Minute: func() { w.up = 0 }}
	assertDone(t, w, help(w, 10*time.Minute), 5*time.Minute+limit-helperPause)
}

func TestSentinelsReachTheMasterAgainBeforeACommand(t *testing.T) {
	t.Run("the promotion", func(t *testing.T) {
		w := noMaster()
		w.after = func(command string) {
			if command == "priority r-0" {
				w.after, w.up = nil, 3
			}
		}
		help(w, 5*time.Minute)
		assert.Empty(t, w.masters(), "%v", w.log)
		assert.Equal(t, parkedPriority, w.priority["r-0"])
	})
	t.Run("the next failover", func(t *testing.T) {
		w := onlySentinels(7)
		w.up, w.answer = 0, changing{refusal("NOGOODSLAVE No suitable replica to promote"), func() { w.up = 3 }}
		help(w, 5*time.Minute)
		assert.Equal(t, []string{"failover"}, w.log)
	})
	t.Run("the announcement", func(t *testing.T) {
		w := silentHolder()
		w.then = map[time.Duration]func(){3 * time.Minute: func() {
			assert.Equal(t, []string{"r-0"}, w.masters())
			w.up, w.answer, w.log = 3, nil, nil
		}}
		help(w, 5*time.Minute)
		assert.NotContains(t, w.log, "failover")
		assert.Equal(t, "r-2", w.named)
	})
}

func TestNoStepBackWhenTheSentinelsReachTheMaster(t *testing.T) {
	w := onlySentinels(7)
	w.pods["r-0"].Master = true
	help(w, 3*time.Minute)
	assert.Empty(t, w.log, "Sentinel makes the empty one a replica")
}

func TestNamedPodThatAnswersCountsItself(t *testing.T) {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(0), "r-2": replica(0)},
		priority: map[string]int{}, named: "r-1", up: 3,
	}
	help(w, 3*time.Minute)
	assert.Equal(t, []string{"r-1"}, w.masters())
}

func TestOperatorDoesNotWaitForTheSentinels(t *testing.T) {
	w := onlySentinels(0)
	h, _ := helperOf(w, -1)
	assert.NoError(t, h.LeadEmptySet(context.Background(), []string{"r-2"}))
	assert.Equal(t, []string{"r-0"}, w.masters())
}

func TestNoLinkWhenTheSentinelsReachTheOldMaster(t *testing.T) {
	for name, keys := range map[string]int64{"the new master is empty": 0, "the new master has a key": 1} {
		t.Run(name, func(t *testing.T) {
			w := silentHolder()
			w.then = map[time.Duration]func(){3 * time.Minute: func() {
				assert.Equal(t, []string{"r-0"}, w.masters())
				w.pods["r-0"].Keys, w.pods["r-1"] = keys, replica(0)
				w.up, w.log = 3, nil
			}}
			help(w, 5*time.Minute)
			assert.NotContains(t, w.log, "r-1 follows r-0")
		})
	}
}
