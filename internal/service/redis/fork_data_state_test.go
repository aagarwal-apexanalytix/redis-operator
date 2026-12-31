package redis

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseDataState(t *testing.T) {
	info := func(lines ...string) string { return strings.Join(lines, "\r\n") + "\r\n" }
	state, err := ParseDataState(info("run_id:r1", "# Persistence", "loading:0", "async_loading:0", "# Replication", "role:master", "connected_slaves:2",
		"slave0:ip=10.0.0.11,port=6379,state=online,offset=9,lag=0", "slave1:ip=10.0.0.12,port=6379,state=wait_bgsave,offset=0,lag=0",
		"master_replid:abc", "master_replid2:0000", "master_repl_offset:42", "slave_repl_offset:7", "# Keyspace", "db0:keys=3,expires=0", "db1:keys=2,expires=0"))
	require.NoError(t, err)
	require.Equal(t, DataState{
		Master: true, Keys: 5, IDs: []string{"abc"}, Offset: 42, RunID: "r1",
		Online: []string{"10.0.0.11"}, Attached: []string{"10.0.0.11", "10.0.0.12"},
	}, state)

	for name, busy := range map[string]string{"loads": "loading:1", "loads beside": "async_loading:1", "takes a full copy": "master_sync_in_progress:1"} {
		t.Run(name, func(t *testing.T) {
			state, err := ParseDataState(info("role:slave", busy, "# Keyspace"))
			require.NoError(t, err)
			require.True(t, state.Busy)
		})
	}
	state, err = ParseDataState(info("role:slave", "master_host:10.0.0.10", "master_link_status:up", "# Keyspace"))
	require.NoError(t, err)
	require.Equal(t, "10.0.0.10", state.Upstream)
	require.True(t, state.Linked)
	require.Zero(t, state.Keys)
	state, err = ParseDataState(info("role:slave", "master_host:10.0.0.10", "master_link_status:down", "# Keyspace"))
	require.NoError(t, err)
	require.Equal(t, "10.0.0.10", state.Upstream)
	require.False(t, state.Linked)

	for priority, left := range map[string]bool{"0": true, "1": true, "100": false} {
		state, err = ParseDataState(info("role:slave", "slave_priority:"+priority, "# Keyspace"))
		require.NoError(t, err)
		require.Equal(t, left, state.Unpicked, priority)
	}

	_, err = ParseDataState(info("role:master"))
	require.Error(t, err, "no keys must be a fact")
	_, err = ParseDataState(info("# Keyspace"))
	require.Error(t, err)
}
