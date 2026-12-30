package startguard

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// clock moves only when somebody sleeps.
type clock struct{ at time.Time }

func (c *clock) now() time.Time                           { return c.at }
func (c *clock) sleep(_ context.Context, d time.Duration) { c.at = c.at.Add(d) }
func newClock() *clock                                    { return &clock{at: time.Unix(1000, 0)} }
func (c *clock) since(begin time.Time) time.Duration      { return c.at.Sub(begin) }

func TestPrepare(t *testing.T) {
	empty, data := redis.DataState{}, redis.DataState{Keys: 5}
	for _, tt := range []struct {
		name  string
		pods  map[string]redis.DataState
		named string
		rule  string
		took  time.Duration
		conf  string
	}{
		{"a master is there: at once", map[string]redis.DataState{"r-1." + domain: {Master: true, Keys: 5}}, "r-1", "R1", 0, "replica-priority 0\nreplicaof r-1." + domain + " 6379\n"},
		{"named and all empty: at once", map[string]redis.DataState{"r-1." + domain: empty, "r-2." + domain: empty}, "r-0", "R4", 0, "replica-priority 100\n"},
		{"named and another has data: stays down", map[string]redis.DataState{"r-1." + domain: empty, "r-2." + domain: data}, "r-0", "R5", waitFor, "replica-priority 0\nreplicaof r-2." + domain + " 6379\n"},
		{"nobody answers: parked", nil, "", "R5", lookFor, "replica-priority 0\nreplicaof r-1." + domain + " 6379\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			conf := filepath.Join(t.TempDir(), "redis.conf")
			require.NoError(t, os.WriteFile(conf, []byte("port 6379\nreplicaof old 1\n"), 0o600))
			set := setFor(fakeNet{pods: tt.pods, sentinels: allName(tt.named)}, "s0", "s1", "s2")
			c := newClock()
			begin := c.now()
			start, err := prepare(context.Background(), set, conf, c.now, c.sleep)
			require.NoError(t, err)
			assert.Equal(t, tt.rule, start.Rule)
			assert.Equal(t, tt.took, c.since(begin))
			text, err := os.ReadFile(conf)
			require.NoError(t, err)
			assert.Equal(t, "port 6379\n"+tt.conf, string(text))
		})
	}
}
