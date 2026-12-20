package redis

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

// FORK: multi-master after a full roll. Every Redis pod was rescheduled with a new Pod IP, two or
// three of them came up claiming master, and the sentinels are split between the old (retired)
// addresses and the new ones. The observation must converge on exactly one live master.
func TestObserveSentinelsConvergesOnOneMasterAfterFullRoll(t *testing.T) {
	rs, _, objects := newSentinelFixture("10.0.1.10", "10.0.1.11", "10.0.1.12")
	ctx := context.Background()
	voters, err := StandaloneSentinelVoters(ctx, k8sfake.NewSimpleClientset(objects...), rs)
	require.NoError(t, err)
	voters.IgnoreRetiredVotes = true
	rolled := redisCandidates("10.0.2.20", "10.0.2.21", "10.0.2.22")
	live := map[string]bool{"10.0.2.20": true, "10.0.2.21": true, "10.0.2.22": true}

	for _, tc := range []struct {
		name    string
		reports [3]map[string]string
	}{
		{
			name: "two masters, sentinels split old/old/new",
			reports: [3]map[string]string{
				epochReport("10.0.0.20", "5", "s_down,o_down,master"),
				epochReport("10.0.0.21", "5", "s_down,master"),
				epochReport("10.0.2.21", "5", "master"),
			},
		},
		{
			name: "three masters, sentinels split old/new at a newer epoch",
			reports: [3]map[string]string{
				epochReport("10.0.0.22", "6", "s_down,master,disconnected"),
				epochReport("10.0.2.20", "7", "master"),
				epochReport("10.0.0.20", "6", "s_down,o_down,master"),
			},
		},
		{
			name: "two masters, two sentinels agree on a new IP, one on an old one",
			reports: [3]map[string]string{
				epochReport("10.0.2.22", "9", "master"),
				epochReport("10.0.0.21", "9", "s_down,master"),
				epochReport("10.0.2.22", "9", "master"),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeRedisClient{sentinelMasterByHost: map[string]map[string]string{
				"10.0.1.10": tc.reports[0], "10.0.1.11": tc.reports[1], "10.0.1.12": tc.reports[2],
			}}
			obs, err := ObserveSentinels(ctx, client, voters, rolled, false)
			require.NoError(t, err)
			assert.False(t, obs.Pending(), "election must not stall")
			assert.False(t, obs.ElectionDisputed(), "election must not stay disputed")
			assert.True(t, live[obs.ElectedHost], "elected %q must be a live rolled pod", obs.ElectedHost)
			assert.Positive(t, obs.RetiredVotes)
		})
	}
}
