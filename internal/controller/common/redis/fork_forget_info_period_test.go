package redis

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type refusal string

func (r refusal) Error() string { return string(r) }
func (r refusal) RedisError()   {}

func each(text string) (events []string) {
	for _, host := range goneSentinels {
		events = append(events, host+" "+text)
	}
	return events
}

// A Sentinel reads the replicas from the master once per INFO period, 10 s. Until then it has none to promote.
func TestAskForTheReplicasOftenDuringARound(t *testing.T) {
	m := newMixUp(t)
	known := m.onReset
	m.onReset = func(host string) error { m.states[host] = nil; return nil }
	m.onPause = func() {
		require.Equal(t, append(each("1.001s"), each("reset")...), m.events, "own value only when the replicas are known")
		for _, host := range goneSentinels {
			require.NoError(t, known(host))
		}
	}
	require.NoError(t, m.check())
	require.Equal(t, slices.Concat(each("1.001s"), each("reset"), each("10s")), m.events)
	require.Equal(t, learnPoll, m.paused)
	require.InDelta(t, resetTimeout, m.resetLimit, float64(time.Second))

	m.clock = m.clock.Add(time.Hour)
	require.NoError(t, m.check())
	require.Len(t, m.events, 9, "nothing to do without a round")
}

func ownPeriods(t *testing.T, m *mixUp) {
	t.Helper()
	for _, host := range goneSentinels {
		require.Equal(t, 10*time.Second, m.periods[host])
	}
}

func TestPutTheInfoPeriodBack(t *testing.T) {
	second := goneSentinels[1]
	t.Run("a value that somebody set", func(t *testing.T) {
		m := newMixUp(t)
		m.periods[second] = 7 * time.Second
		require.NoError(t, m.check())
		require.Equal(t, 7*time.Second, m.periods[second])
	})
	t.Run("the replicas do not come", func(t *testing.T) {
		m := newMixUp(t)
		m.onReset = func(host string) error { m.states[host] = nil; return nil }
		require.NoError(t, m.check())
		ownPeriods(t, m)
		require.Equal(t, learnWait, m.paused, "not longer")
	})
	t.Run("the Sentinels answer slowly", func(t *testing.T) {
		m := newMixUp(t)
		start := time.Time{}
		m.onReset = func(host string) error {
			m.states[host], start = nil, m.clock
			m.onRead = func() { m.clock = m.clock.Add(2 * time.Second) }
			return nil
		}
		require.NoError(t, m.check())
		ownPeriods(t, m)
		require.LessOrEqual(t, m.clock.Sub(start), learnWait+2*time.Second)
	})
	t.Run("a reset fails", func(t *testing.T) {
		m := newMixUp(t)
		m.onReset = func(string) error { return errors.New("i/o timeout") }
		require.Error(t, m.check())
		ownPeriods(t, m)
	})
	t.Run("the operator stops during the round", func(t *testing.T) {
		m := newMixUp(t)
		ctx, cancel := context.WithCancel(m.ctx)
		m.ctx = ctx
		good := m.onReset
		m.onReset = func(host string) error { cancel(); return good(host) }
		_ = m.check()
		ownPeriods(t, m)
	})
}

func TestPutTheInfoPeriodBackLater(t *testing.T) {
	second := goneSentinels[1]
	t.Run("a Sentinel pod is not running at the first check", func(t *testing.T) {
		m := newMixUp(t)
		m.periods[second] = roundInfoPeriod
		pods := m.k8s.CoreV1().Pods("default")
		pod, err := pods.Get(t.Context(), "example-sentinel-1", metav1.GetOptions{})
		require.NoError(t, err)
		for _, phase := range []corev1.PodPhase{corev1.PodPending, corev1.PodRunning} {
			require.Equal(t, roundInfoPeriod, m.periods[second])
			pod.Status.Phase = phase
			pod, err = pods.UpdateStatus(t.Context(), pod, metav1.UpdateOptions{})
			require.NoError(t, err)
			m.masters[goneSentinels[0]]["flags"] = "s_down,master"
			require.NoError(t, m.check())
		}
		ownPeriods(t, m)
	})
	t.Run("the operator was killed during a round", func(t *testing.T) {
		m := newMixUp(t)
		for _, host := range goneSentinels {
			m.periods[host] = roundInfoPeriod
			m.states[host] = liveReplicas(redisservice.SentinelReplicaState{Host: "10.0.0.12"})
		}
		m.masters[second]["flags"] = "s_down,master"
		require.NoError(t, m.check())
		ownPeriods(t, m)
		require.Empty(t, m.resets)
	})
	t.Run("a Sentinel does not answer at the end", func(t *testing.T) {
		m := newMixUp(t)
		m.periods[second] = 7 * time.Second
		good := m.onReset
		m.onReset = func(host string) error { m.periodErr[second] = errors.New("i/o timeout"); return good(host) }
		require.NoError(t, m.check())
		require.Equal(t, roundInfoPeriod, m.periods[second])
		require.Equal(t, 10*time.Second, m.periods[goneSentinels[2]], "the others have theirs")
		require.NoError(t, m.check())
		delete(m.periodErr, second)
		require.NoError(t, m.check())
		require.Equal(t, 7*time.Second, m.periods[second], "tried on every pass")
	})
}

func TestRoundWithoutTheCommand(t *testing.T) {
	t.Run("all refuse", func(t *testing.T) {
		var lines []string
		m := newMixUp(t)
		m.ctx = log.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
		for _, host := range goneSentinels {
			m.periodErr[host] = refusal("ERR Unknown sentinel subcommand 'DEBUG'")
		}
		require.NoError(t, m.check())
		require.Equal(t, each("reset"), m.events)
		require.Zero(t, m.paused)
		require.Contains(t, strings.Join(lines, "\n"), "cannot ask for its replicas more often")
		lines = nil
		require.NoError(t, m.check())
		require.NotContains(t, strings.Join(lines, "\n"), "trying again on the next check")
	})
	// Its node can be gone, together with the master: the others may start a failover now.
	t.Run("one does not answer", func(t *testing.T) {
		m := newMixUp(t)
		m.periodErr[goneSentinels[1]] = errors.New("i/o timeout")
		for range foreignRounds + 1 {
			require.ErrorContains(t, m.check(), "i/o timeout")
			require.True(t, m.soon)
		}
		require.Empty(t, m.resets)
		require.Equal(t, 10*time.Second, m.periods[goneSentinels[0]])
		delete(m.periodErr, goneSentinels[1])
		require.NoError(t, m.check())
		require.Equal(t, goneSentinels, m.resets, "at once, and not counted before")
	})
	t.Run("one refuses", func(t *testing.T) {
		m := newMixUp(t)
		m.periodErr[goneSentinels[0]] = refusal("NOPERM")
		require.NoError(t, m.check())
		require.Equal(t, slices.Concat(each("1.001s")[1:], each("reset"), each("10s")[1:]), m.events)
		require.Empty(t, m.listedBy())
	})
}

// An address that the set got again is no old entry any more. When it is gone once more, that is a new one.
func TestForgetAnAddressThatTheSetHadTwice(t *testing.T) {
	f := newGoneFixture(t, down(2*time.Minute))
	for range 3 {
		require.NoError(t, f.check())
	}
	require.Equal(t, goneSentinels, f.resets)
	require.NoError(t, f.check())
	require.Len(t, f.resets, 3, "once per hour while it stays away")

	f.masters[goneSentinels[0]]["flags"] = "s_down,master"
	f.ownForOneCheck(t)
	f.masters[goneSentinels[0]]["flags"] = "master"
	for range 3 {
		require.NoError(t, f.check())
	}
	require.Len(t, f.resets, 6, "also when the set was not settled while it had the address")

	f.clock = f.clock.Add(forgetAgainAfter)
	require.NoError(t, f.check())
	require.Len(t, f.resets, 7, "the time is up")
}

// ownForOneCheck gives the third pod of the set the address goneHost during one check.
func (f *goneFixture) ownForOneCheck(t *testing.T) {
	t.Helper()
	own := f.pods[2].DeepCopy()
	own.Status.PodIP, own.Status.PodIPs = goneHost, nil
	for i, pod := range []*corev1.Pod{own, f.pods[2]} {
		_, err := f.k8s.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), pod, metav1.UpdateOptions{})
		require.NoError(t, err)
		if i == 0 {
			require.NoError(t, f.check())
		}
	}
}

func TestForgetAnAddressThatAnotherSetHadInBetween(t *testing.T) {
	m := newMixUp(t)
	mixed, round := m.states, m.onReset
	gone := func() {
		m.onReset = nil
		m.states = map[string][]redisservice.SentinelReplicaState{}
		for _, host := range goneSentinels {
			m.states[host] = liveReplicas(down(2 * time.Minute))
		}
		for range 4 {
			require.NoError(t, m.check())
		}
	}
	gone()
	require.Len(t, m.resets, 3)
	m.states, m.onReset = mixed, round
	require.NoError(t, m.check())
	require.Len(t, m.resets, 6)
	gone()
	require.Len(t, m.resets, 9)
}

func TestCountTheRoundsAnewForAnAddressThatTheSetHadItself(t *testing.T) {
	m := newMixUp(t)
	m.onReset = nil
	for range foreignRounds + 1 {
		require.NoError(t, m.check())
		m.clock = m.clock.Add(foreignRoundWait)
	}
	require.Len(t, m.resets, 3*foreignRounds)
	m.ownForOneCheck(t)
	require.NoError(t, m.check())
	require.Len(t, m.resets, 3*foreignRounds+3)
}

// The address left while a repetition was due and comes back later: that is a new mix-up.
func TestLookOftenForANewMixUpAfterAFailedRound(t *testing.T) {
	m := newMixUp(t)
	m.onReset = func(string) error { return errors.New("i/o timeout") }
	require.Error(t, m.check())
	listed := m.states
	m.states = map[string][]redisservice.SentinelReplicaState{}
	for _, host := range goneSentinels {
		m.states[host] = liveReplicas(redisservice.SentinelReplicaState{Host: "10.0.0.12"})
	}
	m.clock = m.clock.Add(40 * time.Minute)
	require.NoError(t, m.check())
	m.states = listed
	m.takeOver()
	require.NoError(t, m.check())
	require.True(t, m.soon)
}

func TestDropRecordsOnlyOfTheOwnSentinels(t *testing.T) {
	h := &healer{}
	rs := &rsvb2.RedisSentinel{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "default"}}
	other := "default/" + rs.GetStatefulSetName() + "-b-" + rs.GetStatefulSetName() + "-0/" + goneHost
	h.forgotten.Store("default/"+rs.GetStatefulSetName()+"-0/"+goneHost, time.Now())
	h.forgotten.Store(other, time.Now())
	h.dropRecords(rs, func(string) bool { return true })
	var left []string
	h.forgotten.Range(func(key, _ any) bool { left = append(left, key.(string)); return true })
	require.Equal(t, []string{other}, left)
}
