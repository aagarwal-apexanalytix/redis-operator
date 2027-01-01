package redissentinel

import (
	"context"
	"slices"
	"strings"

	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// unmanagedRecord is what the last check of a set found.
type unmanagedRecord struct {
	seen     []string // every host that answered
	reported []string // those of the last event
}

// reportReplicas (FORK) reports the replicas that answer and do not belong to the set. Nothing else is done about an
// unmanaged one, because a reader of its own may be wanted. One that leads, or that a Sentinel could promote, needs a
// person and counts as unexpected; any other has its own metric. A host counts once two checks in a row saw it.
// Without a check both values stay.
func (r *RedisSentinelReconciler) reportReplicas(ctx context.Context, instance *rsvb2.RedisSentinel, report redis.ReplicaReport) {
	unexpected := report.Unexpected
	if report.Unmanaged != nil {
		mayLead, readers := r.seenTwice(instance, report.Unmanaged)
		unexpected = append(unexpected, mayLead...)
		r.reportUnmanagedReplicas(ctx, instance, readers)
	}
	r.reportUnexpectedReplicas(ctx, instance, unexpected)
}

// seenTwice returns the replicas that the last check saw too, and keeps those of this one for the next.
func (r *RedisSentinelReconciler) seenTwice(instance *rsvb2.RedisSentinel, replicas []redis.UnmanagedReplica) (mayLead, readers []string) {
	key := client.ObjectKeyFromObject(instance)
	record := r.unmanagedRecordOf(key)
	before := record.seen
	record.seen = nil
	for _, replica := range replicas {
		record.seen = append(record.seen, replica.Host)
		if !slices.Contains(before, replica.Host) {
			continue
		}
		text := replica.Host
		if replica.Unsure {
			text += " (can be a cache of another set: the pods of all namespaces may not be listed)"
		}
		if replica.MayLead {
			mayLead = append(mayLead, text+" (not managed here, leads or can be promoted)")
		} else {
			readers = append(readers, text)
		}
	}
	r.unmanaged.Store(key, record)
	slices.Sort(mayLead)
	slices.Sort(readers)
	return mayLead, readers
}

func (r *RedisSentinelReconciler) unmanagedRecordOf(key types.NamespacedName) unmanagedRecord {
	if value, ok := r.unmanaged.Load(key); ok {
		return value.(unmanagedRecord)
	}
	return unmanagedRecord{}
}

// reportUnmanagedReplicas sets the metric, and writes a log line and an event only when the list is another one.
func (r *RedisSentinelReconciler) reportUnmanagedReplicas(ctx context.Context, instance *rsvb2.RedisSentinel, hosts []string) {
	monitoring.RedisSentinelUnmanagedReplicas.WithLabelValues(instance.Namespace, instance.Name).Set(float64(len(hosts)))
	key := client.ObjectKeyFromObject(instance)
	record := r.unmanagedRecordOf(key)
	if slices.Equal(record.reported, hosts) {
		return
	}
	record.reported = hosts
	r.unmanaged.Store(key, record)
	if len(hosts) == 0 {
		log.FromContext(ctx).Info("No replica that is not managed here any more")
		return
	}
	message := "Replicas that are not managed here and that no Sentinel promotes: " + strings.Join(hosts, ", ")
	log.FromContext(ctx).Info(message)
	if r.Recorder != nil {
		r.Recorder.Event(instance, corev1.EventTypeNormal, "UnmanagedReplica", message)
	}
}

// dropReplicaReport drops all that is kept for a set that is deleted.
func (r *RedisSentinelReconciler) dropReplicaReport(key types.NamespacedName) {
	r.unmanaged.Delete(key)
	monitoring.RedisSentinelUnexpectedReplicas.DeleteLabelValues(key.Namespace, key.Name)
	monitoring.RedisSentinelUnmanagedReplicas.DeleteLabelValues(key.Namespace, key.Name)
}
