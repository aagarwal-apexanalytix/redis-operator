package redis

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSentinelReplicaStatesReadsRESP2AndRESP3(t *testing.T) {
	for name, reply := range map[string]string{
		"RESP2": "*2\r\n*10\r\n+role-reported\r\n+slave\r\n+ip\r\n+Redis-0.Example.\r\n+flags\r\n+slave\r\n+master-link-status\r\n+ok\r\n+master-host\r\n+Redis-1.Example.\r\n*6\r\n+ip\r\n+10.0.0.9\r\n+flags\r\n+s_down,slave,disconnected\r\n+s-down-time\r\n+61000\r\n",
		"RESP3": "*2\r\n%5\r\n+role-reported\r\n+slave\r\n+ip\r\n+Redis-0.Example.\r\n+flags\r\n+slave\r\n+master-link-status\r\n+ok\r\n+master-host\r\n+Redis-1.Example.\r\n%3\r\n+ip\r\n+10.0.0.9\r\n+flags\r\n+s_down,slave,disconnected\r\n+s-down-time\r\n+61000\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			svc, srv := testSentinelService(t, reply)
			states, err := svc.SentinelReplicaStates(t.Context(), "mymaster")
			require.NoError(t, err)
			require.Equal(t, []SentinelReplicaState{
				{Host: "redis-0.example", MasterHost: "redis-1.example"},
				{Host: "10.0.0.9", Down: true, DownFor: 61 * time.Second},
			}, states)
			require.Equal(t, [][]string{{"SENTINEL", "REPLICAS", "mymaster"}}, srv.recordedCommands())
		})
	}
}

func TestSentinelReplicaStatesIgnoresTheOldLinkOfAMaster(t *testing.T) {
	svc, _ := testSentinelService(t, "*1\r\n%5\r\n+ip\r\n+10.0.0.9\r\n+flags\r\n+slave\r\n+role-reported\r\n+master\r\n+master-link-status\r\n+ok\r\n+master-host\r\n+10.0.0.10\r\n")
	states, err := svc.SentinelReplicaStates(t.Context(), "mymaster")
	require.NoError(t, err)
	require.Equal(t, []SentinelReplicaState{{Host: "10.0.0.9"}}, states)
}

func TestSentinelReplicaStatesRefusesAnIncompleteReply(t *testing.T) {
	for _, reply := range []string{
		"-ERR No such master with that name\r\n",
		"*1\r\n%1\r\n+flags\r\n+slave\r\n",
		"*1\r\n%2\r\n+ip\r\n+10.0.0.9\r\n+flags\r\n+s_down,slave\r\n",
	} {
		svc, _ := testSentinelService(t, reply)
		states, err := svc.SentinelReplicaStates(t.Context(), "mymaster")
		require.Error(t, err)
		require.Empty(t, states)
	}
}

func TestSentinelPeerStatesAsksForTheOtherSentinels(t *testing.T) {
	for hello, silent := range map[string]time.Duration{
		"+last-hello-message\r\n+61000\r\n": 61 * time.Second,
		"+last-hello-message\r\n+?\r\n":     -1,
		"+last-hello-message\r\n+-5\r\n":    -1,
		"+name\r\n+abc\r\n":                 -1,
	} {
		svc, srv := testSentinelService(t, "*1\r\n*6\r\n+ip\r\n+10.0.1.11\r\n+flags\r\n+sentinel\r\n"+hello)
		states, err := svc.SentinelPeerStates(t.Context(), "mymaster")
		require.NoError(t, err)
		require.Equal(t, []SentinelReplicaState{{Host: "10.0.1.11", Silent: silent}}, states)
		require.Equal(t, [][]string{{"SENTINEL", "SENTINELS", "mymaster"}}, srv.recordedCommands())
	}
}

func TestSentinelReplicaStatesNeverMaster(t *testing.T) {
	for name, tc := range map[string]struct {
		fields string
		never  bool
	}{
		"priority 0":                {"+role-reported\r\n+slave\r\n+slave-priority\r\n+0\r\n", true},
		"priority 100":              {"+role-reported\r\n+slave\r\n+slave-priority\r\n+100\r\n", false},
		"a master, priority 0":      {"+role-reported\r\n+master\r\n+slave-priority\r\n+0\r\n", false},
		"the priority is missing":   {"+role-reported\r\n+slave\r\n+name\r\n+abc\r\n", false},
		"the priority is no number": {"+role-reported\r\n+slave\r\n+slave-priority\r\n+?\r\n", false},
		"the role is missing":       {"+name\r\n+abc\r\n+slave-priority\r\n+0\r\n", false},
	} {
		t.Run(name, func(t *testing.T) {
			svc, _ := testSentinelService(t, "*1\r\n%4\r\n+ip\r\n+10.0.0.9\r\n+flags\r\n+slave\r\n"+tc.fields)
			states, err := svc.SentinelReplicaStates(t.Context(), "mymaster")
			require.NoError(t, err)
			require.Equal(t, []SentinelReplicaState{{Host: "10.0.0.9", NeverMaster: tc.never}}, states)
		})
	}
}

func TestSentinelReplicaStatesReadsTheRunID(t *testing.T) {
	svc, _ := testSentinelService(t, "*2\r\n%3\r\n+ip\r\n+10.0.0.9\r\n+flags\r\n+slave\r\n+runid\r\n+abc\r\n%2\r\n+ip\r\n+10.0.0.10\r\n+flags\r\n+slave\r\n")
	states, err := svc.SentinelReplicaStates(t.Context(), "mymaster")
	require.NoError(t, err)
	require.Equal(t, []SentinelReplicaState{{Host: "10.0.0.9", RunID: "abc"}, {Host: "10.0.0.10"}}, states)
}
