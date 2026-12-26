package monitoring

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// RedisSentinelUnexpectedReplicas (FORK) needs a person when it is not 0.
var RedisSentinelUnexpectedReplicas = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "redissentinel_unexpected_replicas",
	Help: "Replicas connected to the master of the set that do not belong to the set.",
}, []string{"namespace", "instance"})

func RegisterRedisSentinelMetrics() {
	metrics.Registry.MustRegister(RedisSentinelUnexpectedReplicas)
}
