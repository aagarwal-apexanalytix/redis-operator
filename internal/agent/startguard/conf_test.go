package startguard

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const saved = "port 6379\nreplicaof old-0 6379\nsave \"\"\nREPLICAOF old-1 6379\nreplica-priority 0\ninclude /etc/redis/external.conf\n"

func TestConfigure(t *testing.T) {
	const kept = "port 6379\nsave \"\"\ninclude /etc/redis/external.conf\n"
	for _, tt := range []struct {
		name string
		way  Way
		want string
	}{
		{"master: the line that Sentinel saved is gone", Lead, kept + "replica-priority 100\n"},
		{"replica", Follow, kept + "replica-priority 100\nreplicaof r-1.svc 6379\n"},
		{"parked", Park, kept + "replica-priority 0\nreplicaof r-1.svc 6379\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Configure([]byte(saved), Start{Way: tt.way, Pod: "r-1"}, "r-1.svc", "6379")
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
			again, err := Configure(got, Start{Way: tt.way, Pod: "r-1"}, "r-1.svc", "6379")
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(again), "a second start of the container")
		})
	}
}

func TestHoldsFile(t *testing.T) {
	dir := t.TempDir()
	assert.False(t, HoldsFile(dir))
	assert.False(t, HoldsFile(filepath.Join(dir, "missing")))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "dump.rdb"), nil, 0o600))
	assert.True(t, HoldsFile(dir))
	other := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(other, "appendonlydir"), 0o700))
	assert.False(t, HoldsFile(other))
	require.NoError(t, os.WriteFile(filepath.Join(other, "appendonlydir", "appendonly.aof.manifest"), nil, 0o600))
	assert.True(t, HoldsFile(other))
}
