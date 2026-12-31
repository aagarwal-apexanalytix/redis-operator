package startguard

import (
	"testing"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
)

// twoWithData is a set without a master in which two replicas have the same data. The Sentinels refuse a failover
// until r-2 has its link to the new master. From then on r-2 is ahead for them: they read no offset from a master.
func twoWithData() *world {
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": {Keys: 7, Offset: 10}, "r-2": {Keys: 7, Offset: 10}},
		priority: map[string]int{"r-1": normalPriority, "r-2": normalPriority}, named: "r-0",
		answer: refusal("NOGOODSLAVE No suitable replica to promote"),
	}
	w.after = func(command string) {
		if command == "r-2 follows r-1" {
			w.pods["r-2"].Offset, w.answer = 11, nil
		}
	}
	return w
}

func TestRepeatedRequestKeepsThePromotedPod(t *testing.T) {
	w := twoWithData()
	assert.NotZero(t, help(w, 5*time.Minute), "%v", w.log)
	assert.Contains(t, w.log, "promote r-1")
	assert.Equal(t, "r-1", w.named, "the request of the helper must not move its own new master away: %v", w.log)
	assert.Equal(t, []string{"r-1"}, w.masters())
	assert.Equal(t, map[string]int{"r-0": normalPriority, "r-1": normalPriority, "r-2": normalPriority}, w.priority)
}
