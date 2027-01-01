package monitoring

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// RedisSentinelUnmanagedReplicas (FORK) can be wanted, such as a reader of its own. Such a reader needs
// replica-priority 0, else a Sentinel can promote it and it counts as unexpected.
var RedisSentinelUnmanagedReplicas = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "redissentinel_unmanaged_replicas",
	Help: "Replicas that are not managed by the operator and that no Sentinel promotes.",
}, []string{"namespace", "instance"})

// RedisSentinelUnexpectedReplicas (FORK) needs a person when it is not 0.
var RedisSentinelUnexpectedReplicas = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "redissentinel_unexpected_replicas",
	Help: "Replicas that do not belong to the set but are connected to its master or are not forgotten by its Sentinels, or that are not managed here and lead or can be promoted.",
}, []string{"namespace", "instance"})

func RegisterRedisSentinelMetrics() {
	metrics.Registry.MustRegister(RedisSentinelUnexpectedReplicas, RedisSentinelUnmanagedReplicas)
}
