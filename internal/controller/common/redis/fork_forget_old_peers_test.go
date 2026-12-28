package redis

import (
	"errors"
	"strings"
	"testing"
	"time"

	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const oldPeer = "10.0.1.99"

func newPeerFixture(t *testing.T, peer redisservice.SentinelReplicaState) *goneFixture {
	t.Helper()
	f := newGoneFixture(t, down(0))
	for _, host := range goneSentinels {
		f.states[host] = liveReplicas()
	}
	for _, host := range goneSentinels {
		f.peers[host] = append(f.peers[host], peer)
	}
	f.onReset = func(host string) error { f.peers[host] = peersOf(host); return nil }
	return f
}

// Sentinel counts every other Sentinel that it lists for the majority, also the address of a pod that is gone.
func TestForgetOldSentinels(t *testing.T) {
	for name, peer := range map[string]redisservice.SentinelReplicaState{
		"down":                              {Host: oldPeer, Down: true, DownFor: time.Hour, Silent: time.Hour},
		"answers, but monitors another set": {Host: oldPeer, Silent: goneReplicaGrace},
	} {
		t.Run(name, func(t *testing.T) {
			f := newPeerFixture(t, peer)
			for i := range goneSentinels {
				require.NoError(t, f.check())
				require.Equal(t, goneSentinels[:i+1], f.resets, "one at a time")
			}
			require.NoError(t, f.check())
			require.Len(t, f.resets, 3)
		})
	}
}

func TestLeaveOtherSentinelsAlone(t *testing.T) {
	var lines []string
	for name, peer := range map[string]redisservice.SentinelReplicaState{
		"silent for a short time": {Host: oldPeer, Down: true, Silent: goneReplicaGrace - time.Second},
		"unknown time":            {Host: oldPeer, Silent: -1},
		"says hello":              {Host: oldPeer, Silent: time.Second},
		"just replaced":           {Host: oldPeer, Silent: 25 * time.Second},
		"own pod":                 {Host: goneSentinels[0], Silent: time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			lines = nil
			f := newPeerFixture(t, peer)
			f.ctx = log.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
			require.NoError(t, f.check())
			require.Empty(t, f.resets)
			want := 0
			if name == "says hello" {
				want = 1
			}
			require.Equal(t, want, strings.Count(strings.Join(lines, "\n"), "Sentinels that are not of this set"), "one line for all Sentinels")
		})
	}
}

func TestForgetASentinelAddressAgainThatTheSetHadTwice(t *testing.T) {
	old := redisservice.SentinelReplicaState{Host: oldPeer, Silent: time.Hour}
	f := newPeerFixture(t, old)
	f.onReset = nil
	for range 4 {
		require.NoError(t, f.check())
	}
	require.Len(t, f.resets, 3, "once per hour")
	f.h.dropForgotten(f.rs, func(host string) bool { return host == oldPeer })
	require.NoError(t, f.check())
	require.Len(t, f.resets, 3, "not the memory of a replica address")

	pods := f.k8s.CoreV1().Pods("default")
	pod, err := pods.Get(t.Context(), "example-sentinel-2", metav1.GetOptions{})
	require.NoError(t, err)
	own := pod.DeepCopy()
	own.Status.PodIP, own.Status.PodIPs = oldPeer, nil
	_, err = pods.UpdateStatus(t.Context(), own, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, f.check())
	_, err = pods.UpdateStatus(t.Context(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, f.check())
	require.Len(t, f.resets, 4)
}

func TestAskOftenAlsoWhenOneSentinelForgets(t *testing.T) {
	first := goneSentinels[0]
	f := newGoneFixture(t, down(2*time.Minute))
	f.onReset = func(host string) error { f.states[host] = nil; return nil }
	f.onPause = func() { f.states[first] = liveReplicas() }
	require.NoError(t, f.check())
	require.Equal(t, learnPoll, f.paused, "until it tracks the replicas again")
	require.Equal(t, []string{first + " 1.001s", first + " reset", first + " 10s"}, f.events)
	require.InDelta(t, resetTimeout, f.resetLimit, float64(time.Second))

	f = newGoneFixture(t, down(2*time.Minute))
	f.periodErr[first] = errors.New("i/o timeout")
	require.Error(t, f.check())
	require.Empty(t, f.resets, "no reset when it does not answer")
	delete(f.periodErr, first)
	require.NoError(t, f.check())
	require.Equal(t, []string{first}, f.resets, "tried again on the next check")
}
