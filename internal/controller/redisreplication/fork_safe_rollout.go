package redisreplication

import (
	"context"
	"fmt"
	"sync"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/agent/startguard"
	redishealer "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	intctrlutil "github.com/OT-CONTAINER-KIT/redis-operator/internal/controllerutil"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/k8sutils"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	rolloutRetry = 5 * time.Second
	// The master moves only when two looks rolloutLook apart find every copy level.
	rolloutLook = 2 * time.Second
	// The alarm is given when nothing went on for rolloutAlarm, and again every rolloutAlarm.
	rolloutAlarm = 5 * time.Minute
	// rolloutMoves is how often a failover is asked for before that is an alarm of its own.
	rolloutMoves = 2
)

// rolloutRecord is what the operator remembers of a rollout. Nothing in it is needed after a restart: which pods are
// renewed is read from the pods.
type rolloutRecord struct {
	since   time.Time // of the last step
	alarmed time.Time
	level   bool      // every copy was level at the look before
	asked   time.Time // of the last failover
	moves   int
}

// countingRollout (FORK) counts the time of a rollout also in a pass that ends before rollOut: it does so while too few
// Sentinels answer, while a failover hangs, and when a password or a CA does not fit.
func (r *Reconciler) countingRollout(rec func(context.Context, *rrvb2.RedisReplication) (ctrl.Result, error)) func(context.Context, *rrvb2.RedisReplication) (ctrl.Result, error) {
	return func(ctx context.Context, instance *rrvb2.RedisReplication) (ctrl.Result, error) {
		result, err := rec(ctx, instance)
		if err != nil || result.Requeue {
			r.rolloutStalled(ctx, instance, err)
		}
		return result, err
	}
}

// rolloutStalled gives the alarm of a rollout that a pass does not reach. It renews nothing.
func (r *Reconciler) rolloutStalled(ctx context.Context, instance *rrvb2.RedisReplication, cause error) {
	if !k8sutils.HasSafeRollout(instance) {
		return
	}
	key := client.ObjectKeyFromObject(instance)
	record, found := r.rolloutRecordOf(key)
	if !found {
		if state, err := r.podsRenewed(ctx, instance); err != nil || state != podsOld {
			return
		}
	}
	defer func() { r.rollouts.Store(key, record) }()
	record.level = false
	if r.clock().Sub(record.since) < rolloutAlarm || r.clock().Sub(record.alarmed) < rolloutAlarm {
		return
	}
	reason := "the set is not settled, the operator waits for its pods or its Sentinels"
	if step, _, err := r.nextRolloutStep(ctx, instance); err == nil && step.Action == redishealer.RolloutWait {
		reason = step.Reason
	} else if cause != nil {
		reason = cause.Error()
	}
	r.raiseRollout(ctx, instance, &record, reason)
}

func (r *Reconciler) rolloutRecordOf(key types.NamespacedName) (rolloutRecord, bool) {
	if value, found := r.rollouts.Load(key); found {
		return value.(rolloutRecord), true
	}
	return rolloutRecord{since: r.clock()}, false
}

// rollOut (FORK) renews the pods of a set with safeRollout, one step for each pass. It comes last in a pass: by then the
// links and the label of the master are right.
func (r *Reconciler) rollOut(ctx context.Context, instance *rrvb2.RedisReplication) (ctrl.Result, error) {
	key := client.ObjectKeyFromObject(instance)
	r.alarmRefused(ctx, instance, &r.unrolledSets, "SafeRolloutIgnored", "safeRollout", k8sutils.SafeRolloutRefusal(instance))
	if !k8sutils.HasSafeRollout(instance) {
		r.forgetRollout(key)
		return intctrlutil.Reconciled()
	}
	step, voters, err := r.nextRolloutStep(ctx, instance)
	if err != nil {
		return intctrlutil.RequeueE(ctx, err, "could not look at the rollout")
	}
	if step.Action == redishealer.RolloutDone {
		r.forgetRollout(key)
		return intctrlutil.Reconciled()
	}
	record, _ := r.rolloutRecordOf(key)
	defer func() { r.rollouts.Store(key, record) }()
	if step.Action != redishealer.RolloutFailover {
		record.level = false
	}
	switch step.Action {
	case redishealer.RolloutDelete:
		return r.renewPod(ctx, instance, step, &record)
	case redishealer.RolloutFailover:
		return r.moveMaster(ctx, instance, voters, &record)
	}
	r.alarmRollout(ctx, instance, &record, step.Reason)
	return intctrlutil.RequeueAfter(ctx, rolloutRetry, "the rollout waits: "+step.Reason)
}

func (r *Reconciler) nextRolloutStep(ctx context.Context, instance *rrvb2.RedisReplication) (redishealer.RolloutStep, *redishealer.SentinelVoters, error) {
	voters, err := r.linkedSentinelVoters(ctx, instance)
	if err != nil {
		return redishealer.RolloutStep{}, nil, err
	}
	if voters == nil {
		return redishealer.RolloutStep{Reason: "no RedisSentinel watches the set"}, nil, nil
	}
	step, err := r.Healer.NextRolloutStep(ctx, instance, voters)
	if step.Alarm != "" {
		log.FromContext(ctx).Info("WARNING: the rollout goes on, but " + step.Alarm)
	}
	return step, voters, err
}

func (r *Reconciler) renewPod(ctx context.Context, instance *rrvb2.RedisReplication, step redishealer.RolloutStep, record *rolloutRecord) (ctrl.Result, error) {
	err := r.Healer.RenewPod(ctx, instance, step)
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return intctrlutil.RequeueAfter(ctx, rolloutRetry, "the pod is another one by now")
	}
	if err != nil {
		r.alarmRollout(ctx, instance, record, "the pod "+step.Pod+" cannot be deleted: "+err.Error())
		return intctrlutil.RequeueAfter(ctx, rolloutRetry, "the pod could not be deleted")
	}
	*record = rolloutRecord{since: r.clock()}
	monitoring.RedisReplicationRolloutWaiting.WithLabelValues(instance.Namespace, instance.Name).Set(0)
	message := fmt.Sprintf("the pod %s is renewed: %s", step.Pod, step.Reason)
	log.FromContext(ctx).Info("Safe rollout: " + message)
	if r.Recorder != nil {
		r.Recorder.Event(instance, corev1.EventTypeNormal, "PodRenewed", message)
	}
	return intctrlutil.RequeueAfter(ctx, rolloutRetry, "a pod is being renewed")
}

// moveMaster asks for the one failover of a rollout. After one that was refused or came to nothing it waits for twice
// the failover timeout: before that the Sentinels start none themselves either. After the second one a person has to look.
func (r *Reconciler) moveMaster(ctx context.Context, instance *rrvb2.RedisReplication, voters *redishealer.SentinelVoters, record *rolloutRecord) (ctrl.Result, error) {
	now := r.clock()
	if pause := 2 * startguard.Millis(instance.Spec.StartGuard.FailoverTimeout, 30*time.Second); !record.asked.IsZero() && now.Sub(record.asked) < pause {
		return intctrlutil.RequeueAfter(ctx, rolloutRetry, "waiting for the failover")
	}
	if record.moves >= rolloutMoves {
		r.raiseRollout(ctx, instance, record, fmt.Sprintf("%d failovers did not move the master, no further one is asked for", record.moves))
		return intctrlutil.RequeueAfter(ctx, rolloutRetry, "the master did not move")
	}
	if !record.level {
		record.level = true
		return intctrlutil.RequeueAfter(ctx, rolloutLook, "looking again before the master moves")
	}
	record.level = false
	if !r.Healer.HoldFailovers(instance) {
		return intctrlutil.RequeueAfter(ctx, rolloutRetry, "a failover can be running")
	}
	record.asked = now
	record.moves++
	log.FromContext(ctx).Info("Safe rollout: only the master is old, asking a Sentinel for a failover", "try", record.moves)
	if err := r.Healer.MoveMaster(ctx, voters); err != nil {
		log.FromContext(ctx).Error(err, "The failover of the rollout was not accepted")
	}
	return intctrlutil.RequeueAfter(ctx, rolloutRetry, "the master moves")
}

func (r *Reconciler) alarmRollout(ctx context.Context, instance *rrvb2.RedisReplication, record *rolloutRecord, reason string) {
	if r.clock().Sub(record.since) < rolloutAlarm {
		monitoring.RedisReplicationRolloutWaiting.WithLabelValues(instance.Namespace, instance.Name).Set(0)
		return
	}
	r.raiseRollout(ctx, instance, record, reason)
}

// raiseRollout gives the alarm now, and again every rolloutAlarm.
func (r *Reconciler) raiseRollout(ctx context.Context, instance *rrvb2.RedisReplication, record *rolloutRecord, reason string) {
	now := r.clock()
	monitoring.RedisReplicationRolloutWaiting.WithLabelValues(instance.Namespace, instance.Name).Set(1)
	if record.alarmed.IsZero() || now.Sub(record.alarmed) >= rolloutAlarm {
		record.alarmed = now
		r.warn(ctx, instance, "RolloutWaiting", "the pods are not renewed, and nothing is lost by waiting: "+reason)
	}
}

func (r *Reconciler) forgetRollout(key types.NamespacedName) {
	r.rollouts.Delete(key)
	monitoring.RedisReplicationRolloutWaiting.DeleteLabelValues(key.Namespace, key.Name)
}

// alarmRefused names a set that wants an option and cannot have it, at once and again every refusedRepeat.
func (r *Reconciler) alarmRefused(ctx context.Context, instance *rrvb2.RedisReplication, sets *sync.Map, event, option, reason string) {
	key := client.ObjectKeyFromObject(instance)
	if reason == "" {
		sets.Delete(key)
		return
	}
	now := r.clock()
	if value, found := sets.Load(key); found {
		if last := value.(refusedRecord); last.reason == reason && now.Sub(last.reported) < refusedRepeat {
			return
		}
	}
	sets.Store(key, refusedRecord{reason: reason, reported: now})
	r.warn(ctx, instance, event, fmt.Sprintf("%s of %s has no effect: %s", option, key, reason))
}

// holdRollout (FORK) notes that the pods are held before the StatefulSet is written. Without the note an operator could
// not tell later whether the strategy is its own.
func (r *Reconciler) holdRollout(ctx context.Context, instance *rrvb2.RedisReplication) error {
	if !k8sutils.HasSafeRollout(instance) || instance.Status.RolloutHeld {
		return nil
	}
	return r.keepHeld(ctx, instance, true)
}

// releaseRollout (FORK) gives the pods back to Kubernetes after the option was turned off, when each one has the template
// that was just written. Before that the normal rolling update would start that the option prevents.
func (r *Reconciler) releaseRollout(ctx context.Context, instance *rrvb2.RedisReplication) error {
	if !instance.Status.RolloutHeld || k8sutils.HasSafeRollout(instance) {
		return nil
	}
	if !k8sutils.HasOwnStrategy(instance) {
		state, err := r.podsRenewed(ctx, instance)
		if err != nil || state == podsUnknown {
			return err
		}
		if state == podsOld {
			r.alarmRefused(ctx, instance, &r.heldSets, "RolloutHeld", "turning off safeRollout",
				"a pod still has an older template; delete it by hand, copies first and the master last, or turn safeRollout on again")
			return nil
		}
	}
	r.heldSets.Delete(client.ObjectKeyFromObject(instance))
	return r.keepHeld(ctx, instance, false)
}

type renewedState int

const (
	// podsUnknown: the StatefulSet was written just now, or a pod is missing or leaving.
	podsUnknown renewedState = iota
	podsOld
	podsNew
)

func (r *Reconciler) podsRenewed(ctx context.Context, instance *rrvb2.RedisReplication) (renewedState, error) {
	sts, err := r.K8sClient.AppsV1().StatefulSets(instance.Namespace).Get(ctx, instance.GetStatefulSetName(), metav1.GetOptions{})
	if err != nil {
		return podsUnknown, err
	}
	pods, err := redishealer.PodsOfStatefulSet(ctx, r.K8sClient, instance.Namespace, instance.GetStatefulSetName())
	if err != nil || sts.Status.ObservedGeneration != sts.Generation {
		return podsUnknown, err
	}
	state := podsNew
	if len(pods) != int(*instance.Spec.Size) {
		state = podsUnknown
	}
	for i := range pods {
		if pods[i].DeletionTimestamp != nil {
			state = podsUnknown
		} else if pods[i].Labels[appsv1.ControllerRevisionHashLabelKey] != sts.Status.UpdateRevision {
			return podsOld, nil
		}
	}
	return state, nil
}

func (r *Reconciler) keepHeld(ctx context.Context, instance *rrvb2.RedisReplication, held bool) error {
	changed := instance.DeepCopy()
	changed.Status.RolloutHeld = held
	if err := r.Status().Patch(ctx, changed, client.MergeFrom(instance)); err != nil {
		return fmt.Errorf("could not note whether the pods are held: %w", err)
	}
	instance.Status.RolloutHeld, instance.ResourceVersion = held, changed.ResourceVersion
	return nil
}
