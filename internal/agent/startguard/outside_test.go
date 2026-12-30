package startguard

import (
	"context"
	"errors"
	"testing"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
)

func leadFromOutside(w *world, out ...string) error {
	c := newClock()
	set := setFor(fakeNet{})
	set.Client, set.Number = w, -1
	set.Resolve = func(_ context.Context, host string) ([]string, error) {
		if host == "sentinels" {
			return []string{"s-0", "s-1", "s-2"}, nil
		}
		return nil, errors.New("unknown")
	}
	h := NewHelper(set, 0, 0)
	h.Server, h.now, h.sleep = w, c.now, c.sleep
	return h.LeadEmptySet(context.Background(), out)
}

func TestLeadEmptySet(t *testing.T) {
	w := &world{pods: map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(0)}, priority: map[string]int{}, named: "r-1"}
	assert.Error(t, leadFromOutside(w), "r-2 is silent and nobody vouches for it")
	assert.Empty(t, w.log)
	assert.NoError(t, leadFromOutside(w, "r-2"))
	assert.Equal(t, []string{"promote r-1", "r-0 follows r-1"}, w.log, "the one that the Sentinels name")

	w = &world{pods: map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(0)}, priority: map[string]int{}, named: "r-2"}
	assert.NoError(t, leadFromOutside(w, "r-2"))
	assert.Equal(t, []string{"priority r-0", "promote r-0", "failover"}, w.log, "the named one does not run, and Sentinel links the other")

	w = &world{pods: map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(0), "r-2": replica(5)}, priority: map[string]int{}, named: "r-0"}
	assert.Error(t, leadFromOutside(w))
	assert.Empty(t, w.log, "one has data")
}
