package redisreplication

import (
	"context"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common"
	redishealer "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	intctrlutil "github.com/OT-CONTAINER-KIT/redis-operator/internal/controllerutil"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	// A pod is promoted only when two looks emptyMasterLook apart find the same.
	emptyMasterLook  = 2 * time.Second
	emptyMasterRetry = 5 * time.Second
	// The alarm is given after emptyMasterAlarm and again every emptyMasterRepeat.
	emptyMasterAlarm  = 2 * time.Minute
	emptyMasterRepeat = 5 * time.Minute
)

type emptyMasterRecord struct {
	since, alarmed time.Time
	key            string    // of the pods that the first look found
	found          time.Time // when it did
}

// sameAsBefore is true when a look long enough ago found the same pods.
func (r *emptyMasterRecord) sameAsBefore(key string, now time.Time) bool {
	if r.key != key {
		r.key, r.found = key, now
	}
	return now.Sub(r.found) >= emptyMasterLook
}

// replaceEmptyMaster (FORK) comes before the links are repaired. A pod that is back without data must not become
// the master while another one can hold the data: replicas are linked to its name, or Sentinel links them, and copy
// that. So refusing is not enough where the data can be read: that pod is promoted.
func (r *Reconciler) replaceEmptyMaster(ctx context.Context, instance *rrvb2.RedisReplication, round *replicationRound) (ctrl.Result, error) {
	empty, err := r.Healer.RefuseEmptyMaster(ctx, instance, namedHost(round.observation))
	if empty == nil {
		return r.keepMaster(ctx, instance, err)
	}
	monitoring.RedisReplicationEmptyMasterRefused.WithLabelValues(instance.Namespace, instance.Name).Set(1)
	if err != nil {
		log.FromContext(ctx).Error(err, "Could not take the master label from the empty pod", "pod", empty.Master)
	}
	now, set := r.clock(), client.ObjectKeyFromObject(instance)
	value, _ := r.emptyMasters.LoadOrStore(set, emptyMasterRecord{since: now})
	record := value.(emptyMasterRecord)
	defer func() { r.emptyMasters.Store(set, record) }()
	r.alarmEmptyMaster(ctx, instance, empty, &record, now)

	if empty.Promote == "" || round.observation.Pending() {
		record.key = ""
		return intctrlutil.RequeueAfter(ctx, emptyMasterRetry, "refusing an empty master", "reason", empty.Error())
	}
	if !record.sameAsBefore(empty.Key, now) {
		return intctrlutil.RequeueAfter(ctx, emptyMasterLook, "looking at the empty master again")
	}
	if err := round.recheckElection(false); err != nil {
		return retryMasterObservation(ctx, err)
	}
	if round.observation.Pending() || !r.Healer.HoldFailovers(instance) {
		return intctrlutil.RequeueAfter(ctx, emptyMasterRetry, "a failover can be running")
	}
	record.key = ""
	return r.promoteHolder(ctx, instance, empty, round.observation)
}

func (r *Reconciler) keepMaster(ctx context.Context, instance *rrvb2.RedisReplication, err error) (ctrl.Result, error) {
	if err != nil {
		return intctrlutil.RequeueE(ctx, err, "could not check whether the master holds data")
	}
	r.emptyMasters.Delete(client.ObjectKeyFromObject(instance))
	monitoring.RedisReplicationEmptyMasterRefused.WithLabelValues(instance.Namespace, instance.Name).Set(0)
	return intctrlutil.Reconciled()
}

// promoteHolder makes the pod with data the master and the empty one its replica right after that: a Sentinel that
// sees the empty pod as a healthy master would demote the other one again.
func (r *Reconciler) promoteHolder(ctx context.Context, instance *rrvb2.RedisReplication, empty *redishealer.EmptyMasterError, obs *redishealer.SentinelObservation) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("empty", empty.Master, "master", empty.Promote, "unread", empty.Unread)
	logger.Info("WARNING: the master holds no keys, promoting a pod that holds data")
	targets := append([]string{empty.Promote, empty.Master}, empty.Others...)
	if err := r.createRedisReplicationLink(ctx, instance, []string{empty.Promote}, targets, empty.Promote); err != nil {
		logger.Error(err, "Not every pod is linked to the promoted one")
		return intctrlutil.RequeueAfter(ctx, emptyMasterRetry, "")
	}
	if instance.EnableSentinel() {
		if err := r.configureReplicationSentinel(ctx, instance, empty.Promote, obs); err != nil {
			logger.Error(err, "Could not point the Sentinels at the promoted pod")
		}
	}
	// The change of the status wakes the RedisSentinel controller, which points its Sentinels at the pod.
	if err := r.UpdateRedisReplicationMaster(ctx, instance, empty.Promote, false); err != nil {
		return intctrlutil.RequeueE(ctx, err, "")
	}
	labels := common.GetRedisLabels(instance.GetName(), common.SetupTypeReplication, "replication", instance.GetLabels())
	if err := r.Healer.UpdateRedisRoleLabel(ctx, instance.Namespace, labels, instance.Spec.KubernetesConfig.ExistingPasswordSecret, instance.Spec.TLS, empty.Promote); err != nil {
		logger.Error(err, "Could not publish the promoted pod")
	}
	return intctrlutil.RequeueAfter(ctx, emptyMasterRetry, "a pod that holds data was promoted")
}

func (r *Reconciler) alarmEmptyMaster(ctx context.Context, instance *rrvb2.RedisReplication, empty *redishealer.EmptyMasterError, record *emptyMasterRecord, now time.Time) {
	if now.Sub(record.since) < emptyMasterAlarm || (!record.alarmed.IsZero() && now.Sub(record.alarmed) < emptyMasterRepeat) {
		return
	}
	record.alarmed = now
	log.FromContext(ctx).Error(empty, "The set has no usable master, a person has to act")
	if r.Recorder != nil {
		r.Recorder.Event(instance, corev1.EventTypeWarning, "EmptyMasterRefused", empty.Error())
	}
}

func (r *Reconciler) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}
