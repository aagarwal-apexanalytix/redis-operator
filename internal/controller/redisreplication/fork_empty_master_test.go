package redisreplication

import (
	"context"
	"testing"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	redishealer "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestReplaceEmptyMaster(t *testing.T) {
	const e, h, o = "example-replication-0", "example-replication-1", "example-replication-2"
	start := func(t *testing.T, empty *redishealer.EmptyMaster) (*Reconciler, *rrvb2.RedisReplication, *[]string, *time.Time) {
		t.Helper()
		instance := newReplicationInstanceForTest()
		instance.Status.MasterNode = e
		now, linked := time.Now(), []string{}
		r := &Reconciler{
			Client:    clientfake.NewClientBuilder().WithScheme(ctrlClientWith(t).Scheme()).WithObjects(instance).WithStatusSubresource(instance).Build(),
			K8sClient: fake.NewSimpleClientset(),
			Healer:    &fakeHealer{empty: empty},
			Checker:   keyCountsOf(map[string]int64{h: 500, o: 500}),
			Recorder:  record.NewFakeRecorder(10),
			now:       func() time.Time { return now },
			CreateRedisReplicationLink: func(_ context.Context, _ kubernetes.Interface, _ *rrvb2.RedisReplication, targets []string, master string) error {
				linked = append([]string{"master " + master}, targets...)
				return nil
			},
		}
		return r, instance, &linked, &now
	}
	look := func(t *testing.T, r *Reconciler, instance *rrvb2.RedisReplication, obs *redishealer.SentinelObservation) time.Duration {
		t.Helper()
		result, err := r.replaceEmptyMaster(t.Context(), instance, &replicationRound{observation: obs})
		require.NoError(t, err)
		require.Equal(t, result.RequeueAfter > 0, result.Requeue)
		return result.RequeueAfter
	}
	gauge := func(instance *rrvb2.RedisReplication) float64 {
		var metric dto.Metric
		require.NoError(t, monitoring.RedisReplicationEmptyMasterRefused.WithLabelValues(instance.Namespace, instance.Name).Write(&metric))
		return metric.GetGauge().GetValue()
	}
	promotable := func(key string) *redishealer.EmptyMaster {
		return &redishealer.EmptyMaster{Master: e, Promote: h, Others: []string{o}, Holders: []string{h, o}, Key: key}
	}

	t.Run("promoted after two looks", func(t *testing.T) {
		r, instance, linked, now := start(t, promotable("1"))
		require.Equal(t, emptyMasterLook, look(t, r, instance, nil))
		require.Empty(t, *linked)
		*now = now.Add(emptyMasterLook)
		look(t, r, instance, nil)
		require.Equal(t, []string{"master " + h, h, e, o}, *linked, "the empty pod comes right after the promoted one")
		require.Equal(t, h, r.Healer.(*fakeHealer).master)
		r.Healer.(*fakeHealer).empty = nil
		require.Zero(t, look(t, r, instance, nil))
		require.Zero(t, gauge(instance))
	})
	// The whole round, for a set with and without several masters: nothing links a pod to the empty one before.
	for name, masters := range map[string][]string{"one master": {e}, "several masters": {e, h}} {
		t.Run("without Sentinel, "+name, func(t *testing.T) {
			r, instance, linked, now := start(t, promotable("1"))
			r.RedisReplicationTopology = topologyOf(masters, []string{o}, nil)
			r.AttachedReplicasKnown = knownAttached(true)
			for range 2 {
				result, err := r.reconcileReplication(t.Context(), instance)
				require.NoError(t, err)
				require.True(t, result.Requeue)
				*now = now.Add(emptyMasterLook)
			}
			require.Equal(t, []string{"master " + h, h, e, o}, *linked)
			require.Equal(t, h, instance.Status.MasterNode)
		})
	}
	t.Run("another pod between the looks", func(t *testing.T) {
		r, instance, linked, now := start(t, promotable("1"))
		look(t, r, instance, nil)
		*now = now.Add(emptyMasterLook)
		r.Healer.(*fakeHealer).empty = promotable("2")
		look(t, r, instance, nil)
		require.Empty(t, *linked)
	})
	t.Run("a failover is running", func(t *testing.T) {
		r, instance, linked, now := start(t, promotable("1"))
		for range 3 {
			require.Equal(t, emptyMasterRetry, look(t, r, instance, &redishealer.SentinelObservation{FailoverInProgress: true}))
			*now = now.Add(emptyMasterRetry)
		}
		require.Empty(t, *linked)
	})
	t.Run("refused for ever, with an alarm", func(t *testing.T) {
		r, instance, linked, now := start(t, &redishealer.EmptyMaster{Master: e, Unread: []string{h}})
		events := r.Recorder.(*record.FakeRecorder).Events
		for begin := *now; now.Sub(begin) < emptyMasterAlarm; *now = now.Add(emptyMasterRetry) {
			require.Equal(t, emptyMasterRetry, look(t, r, instance, nil))
		}
		require.Empty(t, events)
		for range 13 {
			look(t, r, instance, nil)
			*now = now.Add(time.Minute)
		}
		require.Len(t, events, 3, "after 2, 7 and 12 minutes")
		require.Contains(t, <-events, h, "the pod that cannot be read")
		require.InDelta(t, 1, gauge(instance), 0)
		require.Empty(t, *linked)
	})
}
