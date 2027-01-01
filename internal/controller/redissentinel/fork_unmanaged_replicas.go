package redissentinel

import (
	"context"
	"slices"
	"strings"
	"time"

	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// unmanagedAfter is how long a host must be seen before it counts. The address of a pod that is gone looks alive until
// its Sentinel marks it down, and two checks can be only seconds apart. It is less than the 30 s between two normal
// checks, so that two of those are enough.
const unmanagedAfter = 25 * time.Second

// replicaRecord is what the checks of a set found.
type replicaRecord struct {
	since      map[string]time.Time // every unmanaged host of the last check, with the time it was first seen
	unmanaged  []string             // those last reported as unmanaged
	unexpected []string             // those last reported as unexpected
}

// reportReplicas (FORK) reports the replicas that answer and do not belong to the set. Nothing else is done about an
// unmanaged one, because a reader of its own may be wanted. One that leads, or that a Sentinel could promote, needs a
// person and counts as unexpected; any other has its own metric. A host counts once every check
// of the last 25 s or more saw it. Without a check both values stay.
func (r *RedisSentinelReconciler) reportReplicas(ctx context.Context, instance *rsvb2.RedisSentinel, report redis.ReplicaReport) {
	unexpected := report.Unexpected
	if report.Unmanaged != nil {
		mayLead, readers := r.seenLongEnough(instance, report.Unmanaged)
		unexpected = append(unexpected, mayLead...)
		r.reportUnmanagedReplicas(ctx, instance, readers)
	}
	r.reportUnexpectedReplicas(ctx, instance, unexpected)
}

// seenLongEnough returns the replicas that were first seen at least unmanagedAfter ago and by every check since. The time
// of a host is not renewed, or it would never count while the checks are 5 s apart. A check without the host drops it.
func (r *RedisSentinelReconciler) seenLongEnough(instance *rsvb2.RedisSentinel, replicas []redis.UnmanagedReplica) (mayLead, readers []string) {
	key := client.ObjectKeyFromObject(instance)
	record := r.replicaRecordOf(key)
	before, now := record.since, r.timeNow()
	if record.since = make(map[string]time.Time, len(replicas)); len(replicas) == 0 {
		record.since = before
	}
	for _, replica := range replicas {
		since, known := before[replica.Host]
		if !known {
			since = now
		}
		record.since[replica.Host] = now
		if now.Sub(since) < unmanagedAfter {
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
	r.replicas.Store(key, record)
	slices.Sort(mayLead)
	slices.Sort(readers)
	return mayLead, readers
}

func (r *RedisSentinelReconciler) timeNow() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

func (r *RedisSentinelReconciler) replicaRecordOf(key types.NamespacedName) replicaRecord {
	if value, ok := r.replicas.Load(key); ok {
		return value.(replicaRecord)
	}
	return replicaRecord{}
}

// listChanged keeps the list that the field names, and reports whether it is another one than before. The order of the
// hosts does not count.
func (r *RedisSentinelReconciler) listChanged(instance *rsvb2.RedisSentinel, field func(*replicaRecord) *[]string, hosts []string) bool {
	key := client.ObjectKeyFromObject(instance)
	record := r.replicaRecordOf(key)
	last, sorted := field(&record), slices.Sorted(slices.Values(hosts))
	if slices.Equal(*last, sorted) {
		return false
	}
	*last = sorted
	r.replicas.Store(key, record)
	return true
}

// reportUnmanagedReplicas sets the metric, and writes a log line and an event only when the list is another one.
func (r *RedisSentinelReconciler) reportUnmanagedReplicas(ctx context.Context, instance *rsvb2.RedisSentinel, hosts []string) {
	monitoring.RedisSentinelUnmanagedReplicas.WithLabelValues(instance.Namespace, instance.Name).Set(float64(len(hosts)))
	if !r.listChanged(instance, func(record *replicaRecord) *[]string { return &record.unmanaged }, hosts) {
		return
	}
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
	r.replicas.Delete(key)
	monitoring.RedisSentinelUnexpectedReplicas.DeleteLabelValues(key.Namespace, key.Name)
	monitoring.RedisSentinelUnmanagedReplicas.DeleteLabelValues(key.Namespace, key.Name)
}
