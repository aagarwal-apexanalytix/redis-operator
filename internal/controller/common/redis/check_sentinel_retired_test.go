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

// FORK regression tests for a stall seen in a canary: after an operator roll the
// sentinels kept monitoring the Pod IP of a rescheduled master, every rolled pod came up as a
// standalone master, and the observation stayed Pending forever, so the split-brain was never
// repaired. Reports below are the live shapes, with addresses renamed.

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
	rs, _, objects := newSentinelFixture("10.0.1.10", "10.0.1.11", "10.0.1.12")
	ctx := context.Background()
	voters, err := StandaloneSentinelVoters(ctx, k8sfake.NewSimpleClientset(objects...), rs)
	require.NoError(t, err)
	voters.ExpectedCandidates = 3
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
			// The only vote for a pod is older than a vote for an address that is gone, so there was a
			// failover away from that pod, or it was configured again. Nobody has a say: the operator
			// elects, first the pod with replicas, then the recorded master, then the best offset.
			name: "split epochs, newest vote on a dead address",
			reports: [3]map[string]string{
				epochReport("10.0.0.99", "0", "s_down,master"),
				epochReport("10.0.0.99", "8", "s_down,master,disconnected"),
				epochReport("10.0.0.21", "0", "s_down,master"),
			},
			candidates: pods,
		},
		{
			name: "one newest vote on a dead address, a quorum on a live master",
			reports: [3]map[string]string{
				epochReport("10.0.0.99", "8", "s_down,master,disconnected"),
				epochReport("10.0.0.21", "7", "master"),
				epochReport("10.0.0.21", "7", "master"),
			},
			candidates: pods, wantElected: "10.0.0.21", wantMonitored: 2,
		},
		{
			name:       "restarted sentinels know nothing, the only one that does names a dead address",
			reports:    [3]map[string]string{epochReport("10.0.0.99", "8", "s_down,master"), nil, nil},
			candidates: pods,
		},
		{
			name: "a failover runs, no vote is dropped",
			reports: [3]map[string]string{
				epochReport("10.0.0.99", "8", "master,failover_in_progress"),
				epochReport("10.0.0.21", "7", "master"),
				epochReport("10.0.0.21", "7", "master"),
			},
			candidates: pods, wantPending: true, wantMonitored: 3,
		},
		{
			// A 2-of-3 quorum on a dead IP, one sentinel on a live master.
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
			// Guard: the same while a pod of the set does not exist.
			name: "missing candidate keeps every vote",
			reports: [3]map[string]string{
				epochReport("10.0.0.99", "8", "master"),
				epochReport("10.0.0.21", "0", "master"),
				epochReport("10.0.0.21", "0", "master"),
			},
			candidates: redisCandidates("10.0.0.20", "10.0.0.21"), wantPending: true, wantMonitored: 3,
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
