package monitoring

import "github.com/prometheus/client_golang/prometheus"

// RedisReplicationRolloutWaiting (FORK) needs a person when it stays 1: the pods are not renewed until then.
var RedisReplicationRolloutWaiting = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: metricDescription["RedisReplicationRolloutWaiting"].Name,
	Help: metricDescription["RedisReplicationRolloutWaiting"].Help,
}, metricDescription["RedisReplicationRolloutWaiting"].labels)
