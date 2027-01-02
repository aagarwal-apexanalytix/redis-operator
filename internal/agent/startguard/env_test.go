package startguard

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func envOf(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

func TestSetOf(t *testing.T) {
	good := map[string]string{
		EnvSize: "3", EnvSentinelService: "sentinels", EnvSentinelGroup: "g", "REDIS_PASSWORD": "test\n", EnvSentinelPassword: "other",
	}
	set, err := setOf("my-cache-2."+domain, envOf(good))
	require.NoError(t, err)
	assert.Equal(t, "my-cache", set.Base)
	assert.Equal(t, 2, set.Number)
	assert.Equal(t, "my-cache-0."+domain, set.Host(set.pod(0)))
	assert.Equal(t, "test", set.Redis.Password)
	assert.Equal(t, "6379", set.Redis.Port)
	assert.Equal(t, "26379", set.Sentinel.Port)
	assert.Equal(t, "other", set.Sentinel.Password)

	for name, values := range map[string]map[string]string{
		"r-0":           good,
		"r." + domain:   good,
		"r-0." + domain: {EnvSize: "1", EnvSentinelService: "sentinels", EnvSentinelGroup: "g"},
		"r-1." + domain: {EnvSize: "3"},
	} {
		_, err := setOf(name, envOf(values))
		assert.Error(t, err, name)
	}
}

func TestMillis(t *testing.T) {
	assert.Equal(t, 5*time.Second, Millis("5000", time.Minute))
	assert.Equal(t, time.Minute, Millis("", time.Minute))
	assert.Equal(t, time.Minute, Millis("-1", time.Minute))
}
