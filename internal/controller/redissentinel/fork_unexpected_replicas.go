package redissentinel

import (
	"context"
	"strings"

	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// reportUnexpectedReplicas (FORK) reports replicas that do not belong to this set but are connected to its
// master, or that the resets of the Sentinels did not remove. A person has to look when that stays. Without a check
// (nil) the last value stays, so that an alert does not clear by itself. The log line and the event come only when the
// list is another one; the metric says that it goes on.
func (r *RedisSentinelReconciler) reportUnexpectedReplicas(ctx context.Context, instance *rsvb2.RedisSentinel, hosts []string) {
	if hosts == nil {
		return
	}
	monitoring.RedisSentinelUnexpectedReplicas.WithLabelValues(instance.Namespace, instance.Name).Set(float64(len(hosts)))
	if !r.listChanged(instance, func(record *replicaRecord) *[]string { return &record.unexpected }, hosts) || len(hosts) == 0 {
		return
	}
	message := "Replicas that do not belong to this set: " + strings.Join(hosts, ", ")
	log.FromContext(ctx).Error(nil, message)
	if r.Recorder != nil {
		r.Recorder.Event(instance, corev1.EventTypeWarning, "UnexpectedReplica", message)
	}
}
