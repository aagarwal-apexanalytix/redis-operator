package redis

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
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

	m.clock = m.clock.Add(time.Hour)
	require.NoError(t, m.check())
	require.Len(t, m.events, 9, "nothing to do without a round")
}

func TestPutTheInfoPeriodBack(t *testing.T) {
	second := goneSentinels[1]
	own := func(t *testing.T, m *mixUp) {
		t.Helper()
		for _, host := range goneSentinels {
			require.Equal(t, 10*time.Second, m.periods[host])
		}
	}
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
		own(t, m)
		require.Equal(t, learnWait, m.paused, "not longer")
	})
	t.Run("a reset fails", func(t *testing.T) {
		m := newMixUp(t)
		m.onReset = func(string) error { return errors.New("i/o timeout") }
		require.Error(t, m.check())
		own(t, m)
	})
	t.Run("the operator stops during the round", func(t *testing.T) {
		m := newMixUp(t)
		ctx, cancel := context.WithCancel(m.ctx)
		m.ctx = ctx
		good := m.onReset
		m.onReset = func(host string) error { cancel(); return good(host) }
		_ = m.check()
		own(t, m)
	})
	t.Run("the operator was killed during a round", func(t *testing.T) {
		m := newMixUp(t)
		for _, host := range goneSentinels {
			m.periods[host] = roundInfoPeriod
			m.states[host] = liveReplicas(redisservice.SentinelReplicaState{Host: "10.0.0.12"})
		}
		m.masters[second]["flags"] = "s_down,master"
		require.NoError(t, m.check())
		own(t, m)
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
	for name, tc := range map[string]struct {
		err   error
		again bool
	}{
		"refused":   {refusal("ERR Unknown sentinel subcommand 'DEBUG'"), false},
		"no answer": {errors.New("i/o timeout"), true},
	} {
		t.Run(name, func(t *testing.T) {
			var lines []string
			m := newMixUp(t)
			m.ctx = log.IntoContext(t.Context(), funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{}))
			for _, host := range goneSentinels {
				m.periodErr[host] = tc.err
			}
			require.NoError(t, m.check())
			require.Equal(t, each("reset"), m.events)
			require.Zero(t, m.paused)
			require.Contains(t, strings.Join(lines, "\n"), "cannot ask for its replicas more often")
			lines = nil
			require.NoError(t, m.check())
			require.Equal(t, tc.again, strings.Contains(strings.Join(lines, "\n"), "trying again on the next check"))
		})
	}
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

	replica, states := f.pods[2].DeepCopy(), f.states
	again := replica.DeepCopy()
	again.Status.PodIP, again.Status.PodIPs = goneHost, nil
	pods := f.k8s.CoreV1().Pods(again.Namespace)
	_, err := pods.UpdateStatus(t.Context(), again, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, f.check())
	_, err = pods.UpdateStatus(t.Context(), replica, metav1.UpdateOptions{})
	require.NoError(t, err)
	f.states = states
	for range 3 {
		require.NoError(t, f.check())
	}
	require.Len(t, f.resets, 6)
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
