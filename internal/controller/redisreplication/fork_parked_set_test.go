package redisreplication

import (
	"testing"
	"time"

	redishealer "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/tools/record"
)

func startParked(t *testing.T, set *redishealer.ParkedSet) (healer *fakeHealer, events chan string, look func(after time.Duration) time.Duration) {
	t.Helper()
	r, instance, _, now := startEmpty(t, nil)
	healer = r.Healer.(*fakeHealer)
	healer.parked = set
	return healer, r.Recorder.(*record.FakeRecorder).Events, func(after time.Duration) time.Duration {
		*now = now.Add(after)
		result, err := r.leadParkedSet(t.Context(), instance, &replicationRound{})
		require.NoError(t, err)
		return result.RequeueAfter
	}
}

func TestLeadParkedSet(t *testing.T) {
	t.Run("an empty set gets a master after two looks", func(t *testing.T) {
		healer, _, look := startParked(t, &redishealer.ParkedSet{NoMaster: true, Promotable: true, Out: []string{otherPod}})
		require.Equal(t, emptyMasterLook, look(0))
		require.Empty(t, healer.led)
		look(emptyMasterLook)
		require.Equal(t, [][]string{{otherPod}}, healer.led)
	})
	t.Run("nothing without the option", func(t *testing.T) {
		healer, events, look := startParked(t, nil)
		require.Zero(t, look(0))
		require.Zero(t, look(time.Hour))
		require.Empty(t, healer.led)
		require.Empty(t, events)
	})
	t.Run("a silent pod: alarm after a minute, no promotion", func(t *testing.T) {
		healer, events, look := startParked(t, &redishealer.ParkedSet{NoMaster: true, Silent: []string{otherPod}})
		look(0)
		require.Empty(t, events)
		look(noMasterAlarm)
		require.Contains(t, <-events, otherPod)
		look(time.Second)
		require.Empty(t, events, "not again at once")
		look(emptyMasterRepeat)
		require.Len(t, events, 1)
		require.Empty(t, healer.led)
	})
	t.Run("alarm once when an empty pod was taken", func(t *testing.T) {
		_, events, look := startParked(t, &redishealer.ParkedSet{Taken: backPod, Silent: []string{otherPod}})
		look(0)
		look(time.Minute)
		require.Len(t, events, 1)
		require.Contains(t, <-events, "EmptyMasterTaken")
	})
	t.Run("the priority is put back when the helper is gone", func(t *testing.T) {
		healer, _, look := startParked(t, &redishealer.ParkedSet{Unpicked: []string{otherPod}})
		look(0)
		require.Empty(t, healer.restored, "its helper does it first")
		look(unpickedLimit)
		require.Equal(t, []string{otherPod}, healer.restored)
	})
}

func TestNoMasterGauge(t *testing.T) {
	r, instance, _, now := startEmpty(t, nil)
	healer := r.Healer.(*fakeHealer)
	gauge := func(set *redishealer.ParkedSet) float64 {
		healer.parked = set
		_, err := r.leadParkedSet(t.Context(), instance, &replicationRound{})
		require.NoError(t, err)
		var metric dto.Metric
		require.NoError(t, monitoring.RedisReplicationNoMaster.WithLabelValues(instance.Namespace, instance.Name).Write(&metric))
		return metric.GetGauge().GetValue()
	}
	require.Zero(t, gauge(&redishealer.ParkedSet{NoMaster: true}))
	*now = now.Add(noMasterAlarm)
	require.Equal(t, 1.0, gauge(&redishealer.ParkedSet{NoMaster: true}))
	require.Zero(t, gauge(&redishealer.ParkedSet{}))
}
