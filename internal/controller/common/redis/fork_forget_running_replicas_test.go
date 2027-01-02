package redis

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// mixUp plays what Sentinel does with the address of a cache that belongs to another set: a Sentinel that
// lists it sends it to the master of this set, that master lists it as a replica, and a Sentinel that was
// reset reads its replicas from that master again. The operator of the other set takes the cache back.
type mixUp struct {
	*goneFixture
	takeovers int
}

func newMixUp(t *testing.T) *mixUp {
	t.Helper()
	m := &mixUp{goneFixture: newGoneFixture(t, redisservice.SentinelReplicaState{Host: goneHost, MasterHost: "10.0.9.9"})}
	m.addPod(t, "other", map[string]string{"redis_setup_type": "replication"})
	m.onReset = func(host string) error {
		m.states[host] = nil
		for _, replica := range m.attached {
			m.states[host] = append(m.states[host], redisservice.SentinelReplicaState{Host: replica, MasterHost: "10.0.0.10"})
		}
		return nil
	}
	return m
}

func (m *mixUp) listedBy() (hosts []string) {
	for _, host := range goneSentinels {
		for _, state := range m.states[host] {
			if state.Host == goneHost {
				hosts = append(hosts, host)
			}
		}
	}
	return hosts
}

func (m *mixUp) follow(master string) {
	for _, host := range goneSentinels {
		for i := range m.states[host] {
			if m.states[host][i].Host == goneHost {
				m.states[host][i].MasterHost = master
			}
		}
	}
}

// takeOver lets the Sentinels that list the address act, if there is one.
func (m *mixUp) takeOver() {
	listed := m.listedBy()
	if len(listed) == 0 {
		return
	}
	m.takeovers++
	m.attached = append(m.attached, goneHost)
	for _, host := range goneSentinels {
		if len(listed) < len(goneSentinels) && !slices.Contains(listed, host) {
			m.states[host] = append(m.states[host], redisservice.SentinelReplicaState{Host: goneHost})
		}
	}
	m.follow("10.0.0.10")
}

func (m *mixUp) takeBack() {
	m.attached = m.attached[:2]
	m.follow("10.0.9.9")
}

// A Sentinel that was reset alone lists the address again while the cache is connected to the wrong master.
func TestEndTheMixUpWithAnotherSet(t *testing.T) {
	m := newMixUp(t)
	m.takeOver()
	require.NoError(t, m.check())
	require.Equal(t, []string{goneHost}, m.connected)
	require.Empty(t, m.resets, "a reset while the cache is connected does not remove the entry")
	for range 6 {
		require.NoError(t, m.check())
		m.takeBack()
		require.NoError(t, m.check())
		m.takeOver()
	}
	require.Empty(t, m.listedBy())
	require.Equal(t, 1, m.takeovers)
	require.Equal(t, goneSentinels, m.resets)
}

// The master lists its replicas at once, the Sentinels only see it some seconds later.
func TestDoNotResetWhileTheMasterListsTheCache(t *testing.T) {
	m := newMixUp(t)
	m.attached = append(m.attached, goneHost)
	for range 3 {
		require.NoError(t, m.check())
		require.Equal(t, []string{goneHost}, m.connected)
		require.True(t, m.soon)
	}
	require.Empty(t, m.resets)
	m.takeBack()
	require.NoError(t, m.check())
	require.Equal(t, goneSentinels, m.resets)
	require.False(t, m.soon)
}

func TestLimitTheRoundsForACacheOfAnotherSet(t *testing.T) {
	m := newMixUp(t)
	m.onReset = nil // the entry never goes away
	var lines []string
	m.ctx = log.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
	logged := func(parts ...string) bool {
		return slices.ContainsFunc(lines, func(line string) bool {
			return !slices.ContainsFunc(parts, func(part string) bool { return !strings.Contains(line, part) })
		})
	}
	pass := func(after time.Duration, rounds int) {
		t.Helper()
		m.clock = m.clock.Add(after)
		lines = nil
		require.NoError(t, m.check())
		require.Len(t, m.resets, rounds*len(goneSentinels))
	}
	pass(0, 1)
	require.True(t, logged("resetting all Sentinels", goneHost, `"round"=1`, `"maxRounds"=3`, `"waitBetweenRounds"="5m0s"`), lines)
	pass(foreignRoundWait-time.Second, 1)
	require.True(t, logged("waiting for the next round", `"nextRoundIn"="1s"`), lines)
	require.Empty(t, m.connected)
	pass(time.Second, 2)
	pass(foreignRoundWait, 3)
	pass(foreignRoundWait, 3)
	require.True(t, logged("limit of resets reached", `"rounds"=3`, `"nextTryIn"="55m0s"`), lines)
	require.Equal(t, []string{goneHost}, m.connected, "a person has to look")
	pass(foreignForgetAfter-foreignRoundWait-time.Second, 3)
	pass(time.Second, 4)
}

// One Sentinel that keeps the entry connects the cache again.
func TestRepeatARoundThatDidNotReachEverySentinel(t *testing.T) {
	m := newMixUp(t)
	good := m.onReset
	m.onReset = func(host string) error {
		if host == goneSentinels[1] && len(m.resets) < 4 {
			return errors.New("i/o timeout")
		}
		return good(host)
	}
	require.Error(t, m.check())
	require.True(t, m.soon)
	require.Equal(t, goneSentinels, m.resets, "the others are still reset")
	// Those that were reset need some seconds.
	found := m.states[goneSentinels[0]]
	m.states[goneSentinels[0]] = nil
	require.NoError(t, m.check())
	require.True(t, m.soon)
	m.states[goneSentinels[0]] = found
	require.NoError(t, m.check())
	require.False(t, m.soon)
	require.Equal(t, append(slices.Clone(goneSentinels), goneSentinels[1]), m.resets)
	require.Empty(t, m.listedBy())
}

func TestWaitWhenTheRepetitionFailsToo(t *testing.T) {
	m := newMixUp(t)
	m.onReset = func(string) error { return errors.New("i/o timeout") }
	require.Error(t, m.check())
	require.Error(t, m.check())
	require.Len(t, m.resets, 6)
	require.NoError(t, m.check())
	require.Len(t, m.resets, 6)
	m.clock = m.clock.Add(foreignRoundWait)
	require.Error(t, m.check())
	require.Len(t, m.resets, 9)
	require.NoError(t, m.check())
	require.Len(t, m.resets, 9, "the limit holds for failed rounds too")
}

func TestNoGroupResetUnlessTheSetIsHealthy(t *testing.T) {
	second := goneSentinels[1]
	for name, tc := range map[string]struct {
		change  func(m *mixUp)
		wantErr bool
	}{
		"a failover runs":                     {change: func(m *mixUp) { m.masters[second]["flags"] = "master,failover_in_progress" }},
		"the master is down for one":          {change: func(m *mixUp) { m.masters[second]["flags"] = "s_down,master" }},
		"the master is down for all":          {change: func(m *mixUp) { m.masters[second]["flags"] = "s_down,o_down,master" }},
		"another master for one":              {change: func(m *mixUp) { m.masters[second]["ip"] = "10.0.0.11" }},
		"a Sentinel does not know the others": {change: func(m *mixUp) { m.peers[second] = nil }},
		"a replica is not tracked":            {change: func(m *mixUp) { m.states[second] = m.states[second][1:] }},
		"a Sentinel cannot be read":           {wantErr: true, change: func(m *mixUp) { m.readErr[second] = errors.New("i/o timeout") }},
		"the pod is no master any more":       {wantErr: true, change: func(m *mixUp) { m.role = "slave" }},
		"the master cannot be read":           {wantErr: true, change: func(m *mixUp) { m.readErr["10.0.0.10"] = errors.New("i/o timeout") }},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMixUp(t)
			tc.change(m)
			err := m.check()
			require.Equal(t, tc.wantErr, err != nil, "%v", err)
			require.Empty(t, m.resets)
			require.Nil(t, m.connected, "not checked: the metric keeps its value")
		})
	}
}

// The usual case: a pod of a healthy set was replaced. Its old address never leads to a reset of more than
// one Sentinel per pass, also when something that is no cache has the address now.
func TestReplacedPodNeverLeadsToAGroupReset(t *testing.T) {
	for name, labels := range map[string]map[string]string{
		"nobody has the old address": nil, "another workload has it": {"app": "web"}, "a stopped cache of another set has it": {"redis_setup_type": "replication"},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMixUp(t)
			require.NoError(t, m.k8s.CoreV1().Pods("other").Delete(t.Context(), "other-0", metav1.DeleteOptions{}))
			if labels != nil {
				m.addPod(t, "other", labels)
			}
			for pass := range 12 {
				for _, host := range m.listedBy() {
					m.states[host][2] = down(time.Duration(pass) * 30 * time.Second)
				}
				before := len(m.resets)
				require.NoError(t, m.check())
				require.LessOrEqual(t, len(m.resets)-before, 1)
				require.Empty(t, m.connected)
				require.False(t, m.soon)
				m.clock = m.clock.Add(30 * time.Second)
			}
			require.Equal(t, goneSentinels, m.resets)
			require.Empty(t, m.listedBy())
			m.h.foreign.Range(func(key, _ any) bool { t.Errorf("round counted for %v", key); return true })
		})
	}
}

// A reused address comes up: the Sentinels see that at different times. One that is left out connects the
// cache again.
func TestResetAlsoTheSentinelThatStillSeesTheCacheDown(t *testing.T) {
	for name, age := range map[string]time.Duration{"just now": time.Second, "for long": time.Hour} {
		for _, host := range goneSentinels {
			t.Run(name+" "+host, func(t *testing.T) {
				m := newMixUp(t)
				m.states[host] = liveReplicas(down(age))
				require.NoError(t, m.check())
				require.Equal(t, goneSentinels, m.resets)
				require.Empty(t, m.listedBy())
			})
		}
	}
}

// After a reset a Sentinel knows only the replicas that the master lists. One that is missing there would
// be known to no Sentinel.
func TestNoGroupResetWhileAnOwnReplicaIsNotAttached(t *testing.T) {
	m := newMixUp(t)
	m.attached = []string{"10.0.0.11"}
	require.NoError(t, m.check())
	require.Empty(t, m.resets)
	require.Equal(t, []string{goneHost}, m.connected, "reported")
	require.True(t, m.soon)
	m.attached = []string{"10.0.0.11", "10.0.0.12"}
	require.NoError(t, m.check())
	require.Equal(t, goneSentinels, m.resets)
}

func TestLookOftenOnlyForSomeTime(t *testing.T) {
	m := newMixUp(t)
	m.takeOver()
	// Also a replica of another set that stays connected for hours leads to one such time only.
	for pass := range 400 {
		require.NoError(t, m.check())
		require.Equal(t, time.Duration(pass)*30*time.Second < foreignHunt, m.soon, "pass %d", pass)
		m.clock = m.clock.Add(30 * time.Second)
	}
	require.Empty(t, m.resets)
	m.takeBack()
	require.NoError(t, m.check())
	require.Equal(t, goneSentinels, m.resets, "it is still ended")
}

func TestKeepTheRoundsForTwoAddressesApart(t *testing.T) {
	const second = "10.0.0.98"
	m := newMixUp(t)
	pod := newLabeledRedisPod("other-1", map[string]string{"redis_setup_type": "replication"}, second, corev1.PodRunning, true)
	pod.Namespace = "other"
	require.NoError(t, m.k8s.Tracker().Add(pod))
	list := func() {
		for _, host := range goneSentinels {
			m.states[host] = append(m.states[host], redisservice.SentinelReplicaState{Host: second, MasterHost: "10.0.9.9"})
		}
	}
	list()
	require.NoError(t, m.check())
	require.Equal(t, goneSentinels, m.resets, "both at once in one round")

	m = newMixUp(t)
	require.NoError(t, m.k8s.Tracker().Add(pod))
	require.NoError(t, m.check())
	list()
	m.clock = m.clock.Add(foreignSetWait - time.Second)
	require.NoError(t, m.check())
	require.Len(t, m.resets, 3)
	m.clock = m.clock.Add(time.Second)
	require.NoError(t, m.check())
	require.Len(t, m.resets, 6)
}

func TestLookSoonAfterAFailedRound(t *testing.T) {
	failed := func(t *testing.T) *mixUp {
		t.Helper()
		m := newMixUp(t)
		good := m.onReset
		m.onReset = func(host string) error {
			if host == goneSentinels[1] {
				return errors.New("i/o timeout")
			}
			return good(host)
		}
		require.Error(t, m.check())
		return m
	}
	t.Run("the Sentinel still cannot be read", func(t *testing.T) {
		m := failed(t)
		m.readErr[goneSentinels[1]] = errors.New("i/o timeout")
		require.Error(t, m.check())
		require.True(t, m.soon)
		m.clock = m.clock.Add(foreignSetWait)
		require.Error(t, m.check())
		require.False(t, m.soon, "not for long")
	})
	t.Run("the cache is connected again", func(t *testing.T) {
		m := failed(t)
		m.takeOver()
		m.clock = m.clock.Add(foreignSetWait)
		require.NoError(t, m.check())
		require.True(t, m.soon)
		for range 10 {
			m.clock = m.clock.Add(foreignHunt / 10)
			require.NoError(t, m.check())
		}
		require.False(t, m.soon, "not for hours")
	})
}

func TestLookOftenAgainForTheNextMixUp(t *testing.T) {
	t.Run("the address was gone for some minutes", func(t *testing.T) {
		m := newMixUp(t)
		require.NoError(t, m.check())
		require.Empty(t, m.listedBy())
		m.clock = m.clock.Add(40 * time.Minute)
		for _, host := range goneSentinels {
			m.states[host] = append(m.states[host], redisservice.SentinelReplicaState{Host: goneHost})
		}
		m.takeOver()
		require.NoError(t, m.check())
		require.True(t, m.soon)
	})
	t.Run("new rounds are allowed after the limit", func(t *testing.T) {
		m := newMixUp(t)
		m.onReset = func(string) error { return nil }
		for range foreignRounds {
			require.NoError(t, m.check())
			m.clock = m.clock.Add(foreignRoundWait)
		}
		require.Len(t, m.resets, 9)
		m.takeOver()
		// Never unseen for long enough to count as gone.
		for range 12 {
			require.NoError(t, m.check())
			require.False(t, m.soon)
			m.clock = m.clock.Add(foreignGoneAfter - time.Second)
		}
		require.NoError(t, m.check())
		require.True(t, m.soon)
	})
}

func TestDropOldRecordsOfOtherAddresses(t *testing.T) {
	m := newMixUp(t)
	const old = "ns/set/10.0.0.50"
	m.h.foreign.Store(old, foreignRecord{last: m.clock.Add(-foreignForgetAfter)})
	require.NoError(t, m.check())
	_, found := m.h.foreign.Load(old)
	require.False(t, found)
}
