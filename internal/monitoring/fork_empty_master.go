package monitoring

import "github.com/prometheus/client_golang/prometheus"

// RedisReplicationEmptyMasterRefused (FORK) needs a person when it stays 1.
var RedisReplicationEmptyMasterRefused = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "redisreplication_empty_master_refused",
	Help: "Whether a pod without keys is refused as master because another pod holds data or cannot be read.",
}, []string{"namespace", "instance"})
