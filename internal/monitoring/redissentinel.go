package monitoring

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// RedisSentinelUnexpectedReplicas (FORK) needs a person when it is not 0.
var RedisSentinelUnexpectedReplicas = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "redissentinel_unexpected_replicas",
	Help: "Replicas that do not belong to the set but are connected to its master or are not forgotten by its Sentinels.",
}, []string{"namespace", "instance"})

func RegisterRedisSentinelMetrics() {
	metrics.Registry.MustRegister(RedisSentinelUnexpectedReplicas)
}
