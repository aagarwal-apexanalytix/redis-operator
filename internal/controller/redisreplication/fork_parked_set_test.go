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
	"sigs.k8s.io/controller-runtime/pkg/client"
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

// masterOf is a pod that leads, its process has the name of its first id.
func masterOf(pod string, ids ...string) []redishealer.Master {
	return []redishealer.Master{{Pod: pod, IDs: ids, Run: "run-" + ids[0]}}
}

// The last master had the ids a and b and data.
func TestAlarmWhenTheHistoryEnds(t *testing.T) {
	for name, tt := range map[string]struct {
		next   redishealer.ParkedSet
		alarms int
	}{
		"all lost their data, one starts as the master":     {redishealer.ParkedSet{Masters: masterOf(backPod, "c")}, 1},
		"the same, clients wrote since":                     {redishealer.ParkedSet{Masters: masterOf(backPod, "c"), MasterHasData: true}, 1},
		"the same pod name, a new process":                  {redishealer.ParkedSet{Masters: masterOf(otherPod, "c"), MasterHasData: true}, 1},
		"an empty pod was promoted":                         {redishealer.ParkedSet{Masters: masterOf(backPod, "c", "d"), MasterHasData: true}, 1},
		"two at once are one alarm":                         {redishealer.ParkedSet{Masters: append(masterOf(backPod, "c"), masterOf(otherPod, "d")...), MasterHasData: true}, 1},
		"a second master beside the old one":                {redishealer.ParkedSet{Masters: append(masterOf(otherPod, "a", "b"), masterOf(backPod, "c")...), MasterHasData: true}, 1},
		"a copy was promoted":                               {redishealer.ParkedSet{Masters: masterOf(backPod, "c", "a"), MasterHasData: true}, 0},
		"the master stays":                                  {redishealer.ParkedSet{Masters: masterOf(otherPod, "a", "b"), MasterHasData: true}, 0},
		"it was emptied and stays":                          {redishealer.ParkedSet{Masters: masterOf(otherPod, "a", "b")}, 0},
		"it gave itself a new id, an hour without replicas": {redishealer.ParkedSet{Masters: []redishealer.Master{{Pod: otherPod, IDs: []string{"c"}, Run: "run-a"}}, MasterHasData: true}, 0},
		"the old master was wiped and promoted again":       {redishealer.ParkedSet{Masters: []redishealer.Master{{Pod: otherPod, IDs: []string{"c", "d"}, Run: "run-a"}}, MasterHasData: true}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			set := &redishealer.ParkedSet{Masters: masterOf(otherPod, "a", "b"), MasterHasData: true}
			_, events, look := startParked(t, set)
			look(0)
			require.Empty(t, events)
			*set = tt.next
			look(time.Second)
			look(time.Minute)
			require.Len(t, events, tt.alarms)
			for range tt.alarms {
				require.Contains(t, <-events, "EmptyMasterTaken")
			}
			set.MasterHasData = true
			look(time.Minute)
			look(time.Minute)
			require.Empty(t, events, "once, also when clients write")
		})
	}
}

func TestAlarmWhenAnEmptyPodWasTaken(t *testing.T) {
	t.Run("alarm once when an empty pod was taken, also when the silent pod is back", func(t *testing.T) {
		set := &redishealer.ParkedSet{Masters: masterOf(otherPod, "z"), MasterHasData: true}
		_, events, look := startParked(t, set)
		look(0)
		*set = redishealer.ParkedSet{NoMaster: true, Silent: []string{otherPod}}
		look(time.Second)
		*set = redishealer.ParkedSet{Masters: masterOf(backPod, "a"), MasterHasData: true}
		look(time.Second)
		look(time.Minute)
		require.Len(t, events, 1)
		event := <-events
		require.Contains(t, event, "EmptyMasterTaken")
		require.Contains(t, event, otherPod)
		require.Contains(t, event, "or the set was emptied on purpose")

		*set = redishealer.ParkedSet{NoMaster: true, Silent: []string{backPod, otherPod}}
		look(time.Second)
		*set = redishealer.ParkedSet{Masters: masterOf(backPod, "a"), MasterHasData: true}
		look(time.Second)
		require.Empty(t, events, "the same master is back")

		*set = redishealer.ParkedSet{NoMaster: true, Silent: []string{otherPod}}
		look(time.Second)
		*set = redishealer.ParkedSet{Masters: masterOf(backPod, "b")}
		look(time.Second)
		require.Len(t, events, 1, "its Redis restarted and it was promoted again")
	})
	t.Run("no alarm for a new set that never had data", func(t *testing.T) {
		set := &redishealer.ParkedSet{NoMaster: true, Silent: []string{otherPod}}
		_, events, look := startParked(t, set)
		look(0)
		*set = redishealer.ParkedSet{Masters: masterOf(backPod, "a"), Silent: []string{otherPod}}
		look(time.Second)
		*set = redishealer.ParkedSet{Masters: masterOf(backPod, "a"), MasterHasData: true}
		look(time.Second)
		look(time.Hour)
		require.Empty(t, events)
	})
}

func TestAlarmSurvivesARestartOfTheOperator(t *testing.T) {
	r, instance, _, now := startEmpty(t, nil)
	healer := r.Healer.(*fakeHealer)
	live := func() *rrvb2.RedisReplication {
		var set rrvb2.RedisReplication
		require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(instance), &set))
		return &set
	}
	// Each look is that of a new process, which knows only the object.
	look := func(set *redishealer.ParkedSet) (events int) {
		healer.parked = set
		recorder := record.NewFakeRecorder(10)
		process := &Reconciler{Client: r.Client, Healer: healer, Recorder: recorder, now: r.now}
		_, err := process.leadParkedSet(t.Context(), live(), &replicationRound{})
		require.NoError(t, err)
		return len(recorder.Events)
	}
	before := live().ResourceVersion
	require.Zero(t, look(nil))
	require.Equal(t, before, live().ResourceVersion, "nothing is written without the option")

	require.Zero(t, look(&redishealer.ParkedSet{Masters: masterOf(otherPod, "z"), MasterHasData: true}))
	require.Zero(t, look(&redishealer.ParkedSet{NoMaster: true, Silent: []string{otherPod}}))
	require.Equal(t, &rrvb2.StartGuardStatus{SilentPods: []string{otherPod}, MasterIDs: []string{"run-z", "z"}}, live().Status.StartGuard)
	require.NoError(t, r.UpdateRedisReplicationMaster(t.Context(), live(), otherPod, false))
	require.NotNil(t, live().Status.StartGuard, "another writer of the status keeps it")

	taken := &redishealer.ParkedSet{Masters: masterOf(backPod, "a")}
	require.Equal(t, 1, look(taken))
	require.Nil(t, live().Status.StartGuard, "there is no data to lose now")
	after := live().ResourceVersion
	require.Zero(t, look(taken), "once")
	require.Equal(t, after, live().ResourceVersion, "no write without a change")

	require.Zero(t, look(&redishealer.ParkedSet{Masters: masterOf(backPod, "a"), MasterHasData: true}))
	require.Zero(t, look(&redishealer.ParkedSet{NoMaster: true, Silent: []string{otherPod}}))
	require.Zero(t, look(&redishealer.ParkedSet{NoMaster: true, Promotable: true}), "the silent pod is back and empty")
	require.Equal(t, 1, look(&redishealer.ParkedSet{Masters: masterOf(backPod, "c"), MasterHasData: true}))
	*now = now.Add(10 * time.Minute) // no operator runs: a pod goes silent and another one is promoted
	taken = &redishealer.ParkedSet{Masters: masterOf(otherPod, "b"), MasterHasData: true}
	require.Equal(t, 1, look(taken), "no process saw the silence")
	require.Zero(t, look(taken), "once")

	require.Zero(t, look(nil))
	require.Nil(t, live().Status.StartGuard, "it is removed when the option is turned off")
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
