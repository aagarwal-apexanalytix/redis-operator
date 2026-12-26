package redis

import (
	"context"
	"fmt"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// With resolve-hostnames the operator sends the host name of the master pod, and Sentinel answers
// with the IP address it resolved. Comparing the two as text removed and re-added a healthy master
// on every reconcile, so Sentinel named no master for up to 106 ms, about seven times a day per site.
func TestHealthyMasterIsLeftAloneAndAMovedMasterIsNot(t *testing.T) {
	const (
		host  = "valkey-0.valkey-headless.site.svc.cluster.local"
		other = "valkey-1.valkey-headless.site.svc.cluster.local"
	)
	master := &ConnectionInfo{Host: host, Port: "6379", Aliases: []string{"10.0.0.10", "fd00::10"}}
	// Eight fields, in the order Sentinel sends them. Real replies have more.
	const sentinelMasterReply = "%%8\r\n+name\r\n+site\r\n+ip\r\n+%s\r\n+port\r\n+%s\r\n+runid\r\n+a1\r\n+flags\r\n+master\r\n" +
		"+num-slaves\r\n+2\r\n+num-other-sentinels\r\n+2\r\n+quorum\r\n+2\r\n"
	for _, tc := range []struct {
		name, ip, port string
		repoint        bool
	}{
		{name: "IP address of the pod", ip: "10.0.0.10", port: "6379"},
		{name: "host name of the pod", ip: host, port: "6379"},
		{name: "host name with a trailing dot", ip: host + ".", port: "6379"},
		{name: "IPv6 address of the pod", ip: "fd00:0:0:0:0:0:0:10", port: "6379"},
		{name: "another pod after a failover, by IP", ip: "10.0.0.11", port: "6379", repoint: true},
		{name: "another pod after a failover, by host name", ip: other, port: "6379", repoint: true},
		{name: "old IP address of a recreated pod", ip: "10.0.0.9", port: "6379", repoint: true},
		{name: "old IPv6 address of a recreated pod", ip: "fd00::9", port: "6379", repoint: true},
		{name: "unset bootstrap address", ip: "0.0.0.0", port: "6379", repoint: true},
		{name: "wrong port", ip: "10.0.0.10", port: "6380", repoint: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply := fmt.Sprintf(sentinelMasterReply, tc.ip, tc.port)
			srv := startFakeSentinelServer(t, reply, "+OK\r\n", "+OK\r\n")
			sentinelHost, sentinelPort, err := net.SplitHostPort(srv.addr)
			require.NoError(t, err)
			sentinel := NewClient().Connect(&ConnectionInfo{Host: sentinelHost, Port: sentinelPort})

			require.NoError(t, sentinel.SentinelMonitor(context.Background(), master, "site", "2"))

			want := [][]string{{"SENTINEL", "MASTER", "site"}}
			if tc.repoint {
				want = append(want, []string{"SENTINEL", "REMOVE", "site"}, []string{"SENTINEL", "MONITOR", "site", host, "6379", "2"})
			}
			assert.Equal(t, want, srv.recordedCommands())
		})
	}
}
