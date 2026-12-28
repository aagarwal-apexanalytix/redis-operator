package redissentinel

import (
	"errors"
	"testing"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/tools/record"
)

// The reset runs once per version. An entry that turns stale later needs a check on every pass.
func TestReconcileSentinelChecksForGoneReplicasOnEveryPass(t *testing.T) {
	healer := &fakeHealer{}
	r, instance := failoverInProgressSentinelReconciler(t, &fakeChecker{}, healer)
	rr := &rrvb2.RedisReplication{}
	master := podWithIP("example-replication-0", "10.0.0.10")
	for range 3 {
		result, err := r.configureSentinels(t.Context(), instance, rr, master)
		require.NoError(t, err)
		require.Equal(t, sentinelResyncInterval, result.RequeueAfter)
	}
	require.Equal(t, 1, healer.resets)
	require.Equal(t, 3, healer.forgets)

	healer.soon = true
	result, err := r.configureSentinels(t.Context(), instance, rr, master)
	require.NoError(t, err)
	require.Equal(t, foreignResyncInterval, result.RequeueAfter)

	healer.forgetErr = errors.New("apiserver timeout")
	result, err = r.configureSentinels(t.Context(), instance, rr, master)
	require.NoError(t, err)
	require.Equal(t, foreignResyncInterval, result.RequeueAfter, "a failed round is repeated soon")
	healer.soon = false
	result, err = r.configureSentinels(t.Context(), instance, rr, master)
	require.NoError(t, err)
	require.Equal(t, sentinelResyncInterval, result.RequeueAfter)
	require.Equal(t, 1, healer.resets)
}

func TestReconcileSentinelReportsUnexpectedReplicas(t *testing.T) {
	healer := &fakeHealer{connected: []string{"10.0.0.99"}}
	r, instance := failoverInProgressSentinelReconciler(t, &fakeChecker{}, healer)
	recorder := record.NewFakeRecorder(5)
	r.Recorder = recorder
	registry := prometheus.NewRegistry()
	registry.MustRegister(monitoring.RedisSentinelUnexpectedReplicas)
	gauge := func() float64 {
		families, err := registry.Gather()
		require.NoError(t, err)
		return families[0].GetMetric()[0].GetGauge().GetValue()
	}
	_, err := r.configureSentinels(t.Context(), instance, &rrvb2.RedisReplication{}, podWithIP("example-replication-0", "10.0.0.10"))
	require.NoError(t, err)
	require.InDelta(t, 1, gauge(), 0)
	require.Contains(t, <-recorder.Events, "UnexpectedReplica")

	// nil means that nothing was checked: the value stays.
	for _, next := range []struct {
		connected []string
		value     float64
	}{{nil, 1}, {[]string{}, 0}} {
		healer.connected = next.connected
		_, err = r.configureSentinels(t.Context(), instance, &rrvb2.RedisReplication{}, podWithIP("example-replication-0", "10.0.0.10"))
		require.NoError(t, err)
		require.InDelta(t, next.value, gauge(), 0)
		require.Empty(t, recorder.Events)
	}
}
