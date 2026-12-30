package redisreplication

import (
	"testing"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	redishealer "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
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
	t.Run("the priority is put back when the helper is gone", func(t *testing.T) {
		healer, _, look := startParked(t, &redishealer.ParkedSet{Unpicked: []string{otherPod}})
		look(0)
		require.Empty(t, healer.restored, "its helper does it first")
		look(unpickedLimit)
		require.Equal(t, []string{otherPod}, healer.restored)
	})
}

func TestAlarmWhenAnEmptyPodWasTaken(t *testing.T) {
	t.Run("alarm once when an empty pod was taken, also when the silent pod is back", func(t *testing.T) {
		set := &redishealer.ParkedSet{NoMaster: true, Silent: []string{otherPod}}
		_, events, look := startParked(t, set)
		look(0)
		*set = redishealer.ParkedSet{Uncopied: map[string]string{backPod: "a"}}
		look(time.Second)
		look(time.Minute)
		require.Len(t, events, 1)
		require.Contains(t, <-events, "EmptyMasterTaken")

		*set = redishealer.ParkedSet{NoMaster: true, Silent: []string{backPod, otherPod}}
		look(time.Second)
		*set = redishealer.ParkedSet{Uncopied: map[string]string{backPod: "a"}}
		look(time.Second)
		require.Empty(t, events, "the same master is back")

		*set = redishealer.ParkedSet{NoMaster: true, Silent: []string{otherPod}}
		look(time.Second)
		*set = redishealer.ParkedSet{Uncopied: map[string]string{backPod: "b"}}
		look(time.Second)
		require.Len(t, events, 1, "its Redis restarted and it was promoted again")
	})
	t.Run("no alarm for a set that was proven empty", func(t *testing.T) {
		set := &redishealer.ParkedSet{NoMaster: true, Silent: []string{otherPod}}
		_, events, look := startParked(t, set)
		look(0)
		*set = redishealer.ParkedSet{NoMaster: true, Promotable: true}
		look(time.Second)
		*set = redishealer.ParkedSet{Uncopied: map[string]string{backPod: "a"}, Silent: []string{otherPod}}
		look(time.Second)
		look(time.Hour)
		require.Empty(t, events)
	})
}

func TestSetThatCannotHaveTheStartGuardIsNamed(t *testing.T) {
	setGenerateConfigInInitContainer(t, true)
	r, instance, _, now := startEmpty(t, nil)
	events := r.Recorder.(*record.FakeRecorder).Events
	look := func(after time.Duration) {
		*now = now.Add(after)
		_, err := r.leadParkedSet(t.Context(), instance, &replicationRound{})
		require.NoError(t, err)
	}
	look(0)
	require.Empty(t, events, "it does not want it")

	instance.Spec.Size = ptr.To(int32(1))
	instance.Spec.StartGuard = &rrvb2.StartGuard{SentinelService: "sentinels"}
	look(0)
	require.Len(t, events, 1)
	event := <-events
	require.Contains(t, event, "StartGuardIgnored")
	require.Contains(t, event, instance.Name)
	require.Contains(t, event, "one pod")
	look(time.Minute)
	require.Empty(t, events, "not in every pass")
	look(refusedRepeat)
	require.Len(t, events, 1)
	<-events

	instance.Spec.Size = ptr.To(int32(3))
	look(time.Minute)
	require.Empty(t, events)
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
