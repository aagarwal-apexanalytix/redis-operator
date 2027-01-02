package redis

import (
	"testing"
	"time"

	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/require"
)

var twiceEntry = redisservice.SentinelReplicaState{Host: "10.0.0.11"}

// startTwice is a set whose Sentinels all list a pod twice. A reset removes the second entry.
func startTwice(t *testing.T) *goneFixture {
	t.Helper()
	f := newGoneFixture(t, twiceEntry)
	f.onReset = func(host string) error { f.states[host] = liveReplicas(); return nil }
	return f
}

func TestNextSentinelSoonWhileItListsAPodTwice(t *testing.T) {
	f := startTwice(t)
	for i, soon := range []bool{true, true, false, false} {
		require.NoError(t, f.check())
		require.Equal(t, soon, f.soon, "check %d", i)
		require.Equal(t, goneSentinels[:min(i+1, 3)], f.resets, "one Sentinel per check")
	}
}

func TestNotSoonForASentinelThatWasResetForThePodBefore(t *testing.T) {
	f := newGoneFixture(t, twiceEntry) // The entries stay listed.
	for _, soon := range []bool{true, true, false, false} {
		require.NoError(t, f.check())
		require.Equal(t, soon, f.soon)
	}
	require.Equal(t, goneSentinels, f.resets)
}

func TestNotSoonForASecondPodOnTheSameSentinel(t *testing.T) {
	f := startTwice(t)
	f.states[goneSentinels[0]] = liveReplicas(twiceEntry, redisservice.SentinelReplicaState{Host: "10.0.0.12"})
	f.states[goneSentinels[1]], f.states[goneSentinels[2]] = liveReplicas(), liveReplicas()
	require.NoError(t, f.check())
	require.Equal(t, goneSentinels[:1], f.resets)
	require.False(t, f.soon, "one reset removes both")
}

func TestNotSoonWhenTheReplicasDoNotComeBack(t *testing.T) {
	f := startTwice(t)
	f.onReset = func(host string) error { f.states[host] = nil; return nil }
	require.NoError(t, f.check())
	require.Equal(t, goneSentinels[:1], f.resets)
	require.False(t, f.soon)
}

func TestNotSoonForAddressesThatAreGone(t *testing.T) {
	for name, setup := range map[string]func(f *goneFixture, host string){
		"replica": func(f *goneFixture, host string) { f.states[host] = liveReplicas(down(time.Hour)) },
		"Sentinel": func(f *goneFixture, host string) {
			f.states[host] = liveReplicas()
			f.peers[host] = append(peersOf(host), redisservice.SentinelReplicaState{Host: goneHost, Down: true, Silent: time.Hour})
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := startTwice(t)
			setup(f, goneSentinels[1])
			setup(f, goneSentinels[2])
			require.NoError(t, f.check())
			require.Equal(t, goneSentinels[:1], f.resets)
			require.False(t, f.soon)
			require.NoError(t, f.check())
			require.Equal(t, goneSentinels[:2], f.resets, "it is still removed")
			require.False(t, f.soon)
		})
	}
}

func TestPodListedTwiceBeforeAnAddressThatIsGone(t *testing.T) {
	f := startTwice(t)
	f.states[goneSentinels[0]] = liveReplicas(down(time.Hour))
	require.NoError(t, f.check())
	require.Equal(t, goneSentinels[1:2], f.resets)
	require.True(t, f.soon)
	require.NoError(t, f.check())
	require.Equal(t, goneSentinels[1:], f.resets)
	require.False(t, f.soon, "only the address is left")
	require.NoError(t, f.check())
	require.Equal(t, goneSentinels[0], f.resets[2])
}

func TestNoSecondResetBeforeTheFirstSentinelIsSettled(t *testing.T) {
	f := startTwice(t)
	require.NoError(t, f.check())
	require.True(t, f.soon)
	f.peers[goneSentinels[0]] = peersOf(goneSentinels[0])[:1]
	require.NoError(t, f.check())
	require.Len(t, f.resets, 1, "it does not know every other Sentinel yet")
	require.False(t, f.soon)
	f.peers[goneSentinels[0]] = peersOf(goneSentinels[0])
	require.NoError(t, f.check())
	require.Equal(t, goneSentinels[:2], f.resets)
}
