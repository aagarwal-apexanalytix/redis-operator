package monitoring

import "github.com/prometheus/client_golang/prometheus"

// RedisReplicationNoMaster (FORK) needs a person when it stays 1. It exists only for sets with the start guard.
var RedisReplicationNoMaster = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "redisreplication_no_master",
	Help: "Whether a set with the start guard has had no master for a minute, so that it takes no writes.",
}, []string{"namespace", "instance"})

// RedisReplicationEmptyMasterTaken (FORK) needs a person when it rises: data can be lost.
var RedisReplicationEmptyMasterTaken = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "redisreplication_empty_master_taken_total",
	Help: "How often an empty pod became the master although a silent pod or another master could hold data.",
}, []string{"namespace", "instance"})
