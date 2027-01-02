package monitoring

import "github.com/prometheus/client_golang/prometheus"

// RedisReplicationNoMaster (FORK) needs a person when it stays 1. It exists only for sets with the start guard.
var RedisReplicationNoMaster = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: metricDescription["RedisReplicationNoMaster"].Name,
	Help: metricDescription["RedisReplicationNoMaster"].Help,
}, metricDescription["RedisReplicationNoMaster"].labels)

// RedisReplicationEmptyMasterTaken (FORK) needs a person when it rises: data can be lost.
var RedisReplicationEmptyMasterTaken = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: metricDescription["RedisReplicationEmptyMasterTaken"].Name,
	Help: metricDescription["RedisReplicationEmptyMasterTaken"].Help,
}, metricDescription["RedisReplicationEmptyMasterTaken"].labels)
