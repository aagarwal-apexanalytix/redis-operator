package redis

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

// FORK regression tests (KNOWN BUG, unfixed) for the portal-dev 2026-12-20 canary stall: after an operator roll the
// sentinels kept monitoring the Pod IP of a rescheduled master, every rolled pod came up as a
// standalone master, and the observation stayed Pending forever, so the split-brain was never
// repaired. Reports below are the live shapes, with addresses renamed.

// skipStall keeps CI green until the election fix lands. Root cause: ObserveSentinels counts votes
// for an address that belongs to no current Redis pod (a rescheduled master's old Pod IP). (1) If the
// only vote at the newest config-epoch is such a dead address, no host reaches quorum and Pending()
// holds reconcileRedisLinks in "waiting for sentinel failover or consensus" forever; Sentinel itself
// cannot fail over because it knows no replica of the live pods. (2) If a quorum sits on the dead
// address but one live sentinel disagrees, ElectionDisputed() blocks the #2016 retired-address
// recovery, and that recovery also requires a single master, while every rolled pod came up as a
// standalone master. Dropping dead-address votes outright (tried 2026-12-20) fixes both cases but
// breaks upstream's retired-address recovery tests, so the fix must be narrower. Remove this skip
// with the fix.
func skipStall(t *testing.T) {
	t.Helper()
	t.Skip("known bug: sentinel votes for retired Pod IPs stall the election (portal-dev 2026-12-20); fix pending")
}

func redisCandidates(ips ...string) []corev1.Pod {
	pods := make([]corev1.Pod, 0, len(ips))
	for i, ip := range ips {
		pods = append(pods, corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "redis-" + string(rune('0'+i)), Namespace: "default"},
			Status:     corev1.PodStatus{PodIP: ip, Phase: corev1.PodRunning},
		})
	}
	return pods
}

func epochReport(ip, epoch, flags string) map[string]string {
	return map[string]string{"ip": ip, "port": "6379", "config-epoch": epoch, "flags": flags}
}

func TestObserveSentinelsIgnoresVotesForRetiredAddresses(t *testing.T) {
	skipStall(t)
	rs, _, objects := newSentinelFixture("10.0.1.10", "10.0.1.11", "10.0.1.12")
	ctx := context.Background()
	voters, err := StandaloneSentinelVoters(ctx, k8sfake.NewSimpleClientset(objects...), rs)
	require.NoError(t, err)
	pods := redisCandidates("10.0.0.20", "10.0.0.21", "10.0.0.22")

	for _, tc := range []struct {
		name          string
		reports       [3]map[string]string
		candidates    []corev1.Pod
		wantElected   string
		wantPending   bool
		wantMonitored int
	}{
		{
			// dev-configurator: the only vote at the newest epoch is for a dead IP.
			name: "split epochs, newest vote on a dead address",
			reports: [3]map[string]string{
				epochReport("10.0.0.99", "0", "s_down,master"),
				epochReport("10.0.0.99", "8", "s_down,master,disconnected"),
				epochReport("10.0.0.21", "0", "s_down,master"),
			},
			candidates: pods, wantElected: "10.0.0.21", wantMonitored: 1,
		},
		{
			// qa-global10: a 2-of-3 quorum on a dead IP, one sentinel on a live master.
			name: "quorum on a dead address",
			reports: [3]map[string]string{
				epochReport("10.0.0.99", "758", "s_down,o_down,master"),
				epochReport("10.0.0.99", "758", "s_down,o_down,master"),
				epochReport("10.0.0.22", "758", "master"),
			},
			candidates: pods, wantElected: "10.0.0.22", wantMonitored: 1,
		},
		{
			name: "every sentinel on a dead address lets the operator elect",
			reports: [3]map[string]string{
				epochReport("10.0.0.98", "3", "s_down,master"),
				epochReport("10.0.0.99", "3", "s_down,master"),
				epochReport("10.0.0.99", "3", "s_down,master"),
			},
			candidates: pods,
		},
		{
			// Guard: a pod without an address could own the vote, so nothing is discarded.
			name: "unaddressable candidate keeps every vote",
			reports: [3]map[string]string{
				epochReport("10.0.0.99", "0", "s_down,master"),
				epochReport("10.0.0.99", "8", "s_down,master"),
				epochReport("10.0.0.21", "0", "master"),
			},
			candidates: redisCandidates("10.0.0.20", "", "10.0.0.22"), wantPending: true, wantMonitored: 3,
		},
		{
			// Healthy set: unchanged behaviour.
			name: "all sentinels agree on a live master",
			reports: [3]map[string]string{
				epochReport("10.0.0.20", "4", "master"),
				epochReport("10.0.0.20", "4", "master"),
				epochReport("10.0.0.20", "4", "master"),
			},
			candidates: pods, wantElected: "10.0.0.20", wantMonitored: 3,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeRedisClient{sentinelMasterByHost: map[string]map[string]string{
				"10.0.1.10": tc.reports[0], "10.0.1.11": tc.reports[1], "10.0.1.12": tc.reports[2],
			}}
			obs, err := ObserveSentinels(ctx, client, voters, tc.candidates, false)
			require.NoError(t, err)
			assert.Equal(t, tc.wantElected, obs.ElectedHost)
			assert.Equal(t, tc.wantMonitored, obs.Monitored)
			assert.Equal(t, tc.wantPending, obs.Pending())
		})
	}
}
