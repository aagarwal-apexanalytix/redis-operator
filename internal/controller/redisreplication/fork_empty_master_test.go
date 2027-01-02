package redisreplication

import (
	"context"
	"errors"
	"testing"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	redishealer "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const backPod, holderPod, otherPod = "example-replication-0", "example-replication-1", "example-replication-2"

func startEmpty(t *testing.T, empty *redishealer.EmptyMasterError) (*Reconciler, *rrvb2.RedisReplication, *[]string, *time.Time) {
	t.Helper()
	instance := newReplicationInstanceForTest()
	instance.Status.MasterNode = backPod
	now, linked := time.Now(), []string{}
	r := &Reconciler{
		Client:    clientfake.NewClientBuilder().WithScheme(ctrlClientWith(t).Scheme()).WithObjects(instance).WithStatusSubresource(instance).Build(),
		K8sClient: fake.NewSimpleClientset(),
		Healer:    &fakeHealer{empty: empty},
		Checker:   keyCountsOf(map[string]int64{holderPod: 500, otherPod: 500}),
		Recorder:  record.NewFakeRecorder(10),
		now:       func() time.Time { return now },
		CreateRedisReplicationLink: func(_ context.Context, _ kubernetes.Interface, _ *rrvb2.RedisReplication, targets []string, master string) error {
			linked = append([]string{"master " + master}, targets...)
			return nil
		},
	}
	return r, instance, &linked, &now
}

func lookOnce(t *testing.T, r *Reconciler, instance *rrvb2.RedisReplication, obs *redishealer.SentinelObservation) time.Duration {
	t.Helper()
	result, err := r.replaceEmptyMaster(t.Context(), instance, &replicationRound{observation: obs})
	require.NoError(t, err)
	require.Equal(t, result.RequeueAfter > 0, result.Requeue)
	return result.RequeueAfter
}

func refusedGauge(t *testing.T, instance *rrvb2.RedisReplication) float64 {
	t.Helper()
	var metric dto.Metric
	require.NoError(t, monitoring.RedisReplicationEmptyMasterRefused.WithLabelValues(instance.Namespace, instance.Name).Write(&metric))
	return metric.GetGauge().GetValue()
}

func promotableEmpty(key string) *redishealer.EmptyMasterError {
	return &redishealer.EmptyMasterError{Master: backPod, Promote: holderPod, Others: []string{otherPod}, Holders: []string{holderPod, otherPod}, Key: key}
}

func TestReplaceEmptyMaster(t *testing.T) {
	t.Run("promoted after two looks", func(t *testing.T) {
		r, instance, linked, now := startEmpty(t, promotableEmpty("1"))
		require.Equal(t, emptyMasterLook, lookOnce(t, r, instance, nil))
		require.Empty(t, *linked)
		*now = now.Add(emptyMasterLook)
		lookOnce(t, r, instance, nil)
		require.Equal(t, []string{"master " + holderPod, holderPod, backPod, otherPod}, *linked, "the empty pod comes right after the promoted one")
		require.Equal(t, holderPod, r.Healer.(*fakeHealer).master)
		r.Healer.(*fakeHealer).empty = nil
		require.Zero(t, lookOnce(t, r, instance, nil))
		require.Zero(t, refusedGauge(t, instance))
	})
	// The whole round, for a set with and without several masters: nothing links a pod to the empty one before.
	for name, masters := range map[string][]string{"one master": {backPod}, "several masters": {backPod, holderPod}} {
		t.Run("without Sentinel, "+name, func(t *testing.T) {
			r, instance, linked, now := startEmpty(t, promotableEmpty("1"))
			r.RedisReplicationTopology = topologyOf(masters, []string{otherPod}, nil)
			r.AttachedReplicasKnown = knownAttached(true)
			for range 2 {
				result, err := r.reconcileReplication(t.Context(), instance)
				require.NoError(t, err)
				require.True(t, result.Requeue)
				*now = now.Add(emptyMasterLook)
			}
			require.Equal(t, []string{"master " + holderPod, holderPod, backPod, otherPod}, *linked)
			stored := &rrvb2.RedisReplication{}
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(instance), stored))
			require.Equal(t, holderPod, stored.Status.MasterNode)
		})
	}
	t.Run("another pod between the looks", func(t *testing.T) {
		r, instance, linked, now := startEmpty(t, promotableEmpty("1"))
		lookOnce(t, r, instance, nil)
		*now = now.Add(emptyMasterLook)
		r.Healer.(*fakeHealer).empty = promotableEmpty("2")
		lookOnce(t, r, instance, nil)
		require.Empty(t, *linked)
	})
	t.Run("a failover is running", func(t *testing.T) {
		r, instance, linked, now := startEmpty(t, promotableEmpty("1"))
		for range 3 {
			require.Equal(t, emptyMasterRetry, lookOnce(t, r, instance, &redishealer.SentinelObservation{FailoverInProgress: true}))
			*now = now.Add(emptyMasterRetry)
		}
		require.Empty(t, *linked)
	})
}

func TestEmptyMasterIsRefusedForEverWithAnAlarm(t *testing.T) {
	r, instance, linked, now := startEmpty(t, &redishealer.EmptyMasterError{Master: backPod, Unread: []string{holderPod}})
	events := r.Recorder.(*record.FakeRecorder).Events
	for begin := *now; now.Sub(begin) < emptyMasterAlarm; *now = now.Add(emptyMasterRetry) {
		require.Equal(t, emptyMasterRetry, lookOnce(t, r, instance, nil))
	}
	require.Empty(t, events)
	for range 13 {
		lookOnce(t, r, instance, nil)
		*now = now.Add(time.Minute)
	}
	require.Len(t, events, 3, "after 2, 7 and 12 minutes")
	require.Contains(t, <-events, holderPod, "the pod that cannot be read")
	require.InDelta(t, 1, refusedGauge(t, instance), 0)
	require.Empty(t, *linked)
}

// lossClient answers for the servers of a recoveryFixture. A host without data does not answer.
type lossClient struct {
	*fakeSentinelInfoClient
	data map[string]redis.DataState
}

type lossService struct {
	redis.Service
	host string
	data map[string]redis.DataState
}

func (c *lossClient) Connect(info *redis.ConnectionInfo) redis.Service {
	return &lossService{Service: c.fakeSentinelInfoClient.Connect(info), host: info.Host, data: c.data}
}

func (s *lossService) DataState(context.Context) (redis.DataState, error) {
	state, ok := s.data[s.host]
	if !ok {
		return state, errors.New("i/o timeout")
	}
	return state, nil
}

func (s *lossService) SentinelReplicaStates(context.Context, string) ([]redis.SentinelReplicaState, error) {
	return nil, nil
}

// lossHealer decides about the master as in production, the labels are not looked at.
type lossHealer struct {
	*fakeHealer
	real redishealer.Healer
}

func (h *lossHealer) WatchMaster(ctx context.Context, rr *rrvb2.RedisReplication, voters *redishealer.SentinelVoters) (time.Duration, bool, error) {
	return h.real.WatchMaster(ctx, rr, voters)
}

func (h *lossHealer) RefuseEmptyMaster(ctx context.Context, rr *rrvb2.RedisReplication, named string) (*redishealer.EmptyMasterError, error) {
	return h.real.RefuseEmptyMaster(ctx, rr, named)
}

func (h *lossHealer) HoldFailovers(rr *rrvb2.RedisReplication) bool { return h.real.HoldFailovers(rr) }

// The Sentinels still name the old address when the pod is back without data. The light looks at the lost master must
// not hold back the promotion: the replicas soon copy the empty pod.
func TestReconcilePromotesSoonAfterTheEmptyPodIsBack(t *testing.T) {
	const retired = "10.0.9.9"
	f := newRecoveryFixture(t)
	for host := range f.sentinel {
		f.sentinel[host]["ip"], f.sentinel[host]["flags"] = retired, "s_down,o_down,master"
	}
	begin := time.Now()
	now := begin
	f.now = func() time.Time { return now }
	servers := &lossClient{fakeSentinelInfoClient: f.sentinelClient.(*fakeSentinelInfoClient), data: map[string]redis.DataState{
		"10.0.0.11": {Keys: 500, IDs: []string{"a"}, Offset: 20, Upstream: retired},
		"10.0.0.12": {Keys: 500, IDs: []string{"a"}, Offset: 10, Upstream: retired},
	}}
	f.Healer = &lossHealer{fakeHealer: &fakeHealer{}, real: redishealer.NewHealerWithRedisClient(f.K8sClient, servers, f.now)}
	back := 4 * time.Second
	for len(f.writes) == 0 && now.Sub(begin) < time.Minute {
		if now.Sub(begin) >= back {
			servers.data["10.0.0.10"] = redis.DataState{Master: true, IDs: []string{"b"}}
		}
		again := f.reconcile(t)
		require.Positive(t, again)
		if len(f.writes) == 0 {
			now = now.Add(again)
		}
	}
	require.Equal(t, [][]string{{holderPod, backPod, otherPod}}, f.writes)
	require.LessOrEqual(t, now.Sub(begin)-back, 5*time.Second)
}
