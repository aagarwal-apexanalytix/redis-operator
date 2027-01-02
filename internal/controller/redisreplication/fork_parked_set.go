package redisreplication

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	redishealer "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	intctrlutil "github.com/OT-CONTAINER-KIT/redis-operator/internal/controllerutil"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/k8sutils"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	noMasterAlarm = time.Minute
	// A pod gets its priority back from its own helper within seconds, so the operator waits before it does that.
	unpickedLimit = time.Minute
	// The cluster forgets an event after an hour.
	refusedRepeat = time.Hour
)

// parkedRecord is what the operator remembers of a set with the start guard.
type parkedRecord struct {
	emptyMasterRecord           // since: without a master
	silent            []string  // the pods that could hold data at the last look without a master
	masterIDs         []string  // of the masters at the last look at one, nil when none had data
	unpicked          time.Time // since when a pod with a copy has priority 0
}

// refusedRecord is why a set does not get the start guard that it wants, and when that was reported.
type refusedRecord struct {
	reason   string
	reported time.Time
}

// settleMaster (FORK) comes before the links are repaired: a set gets a master that may be one.
func (r *Reconciler) settleMaster(ctx context.Context, instance *rrvb2.RedisReplication, round *replicationRound) (ctrl.Result, error) {
	if result, err := r.leadParkedSet(ctx, instance, round); err != nil || result.Requeue {
		return result, err
	}
	return r.replaceEmptyMaster(ctx, instance, round)
}

// leadParkedSet (FORK) looks after a set whose pods start through the guard: it gives the alarms, makes one pod the
// master when all are proven empty, and puts a priority back that a helper left behind.
func (r *Reconciler) leadParkedSet(ctx context.Context, instance *rrvb2.RedisReplication, round *replicationRound) (ctrl.Result, error) {
	key := client.ObjectKeyFromObject(instance)
	r.alarmUnguarded(ctx, instance, key)
	set, err := r.Healer.LookAtParkedSet(ctx, instance)
	if err != nil {
		return intctrlutil.RequeueE(ctx, err, "could not look at the set")
	}
	if set == nil {
		r.forgetParkedSet(key)
		r.keepRecord(ctx, instance, nil)
		return intctrlutil.Reconciled()
	}
	now := r.clock()
	record := r.parkedRecordOf(instance, key)
	defer func() { r.parkedSets.Store(key, record) }()
	r.alarmNoMaster(ctx, instance, set, &record, now)
	r.alarmTaken(ctx, instance, set, &record)
	r.keepRecord(ctx, instance, record.toKeep())
	r.restorePriorities(ctx, instance, set, &record, now)

	if !set.Promotable || round.observation.Pending() {
		record.key = ""
		return intctrlutil.Reconciled()
	}
	if !record.sameAsBefore("empty,"+strings.Join(set.Out, ","), now) {
		return intctrlutil.RequeueAfter(ctx, emptyMasterLook, "looking at the parked set again")
	}
	if !r.Healer.HoldFailovers(instance) {
		return intctrlutil.RequeueAfter(ctx, emptyMasterRetry, "a failover can be running")
	}
	record.key = ""
	log.FromContext(ctx).Info("No pod of the set holds data, promoting one", "notRunning", set.Out)
	if err := r.Healer.LeadParkedSet(ctx, instance, set.Out); err != nil {
		log.FromContext(ctx).Error(err, "Could not promote a parked pod, trying again")
	}
	return intctrlutil.RequeueAfter(ctx, emptyMasterRetry, "a parked pod was promoted")
}

// parkedRecordOf goes on with what the last operator process kept.
func (r *Reconciler) parkedRecordOf(instance *rrvb2.RedisReplication, key types.NamespacedName) parkedRecord {
	if value, found := r.parkedSets.Load(key); found {
		return value.(parkedRecord)
	}
	if kept := instance.Status.StartGuard; kept != nil {
		return parkedRecord{silent: kept.SilentPods, masterIDs: kept.MasterIDs}
	}
	return parkedRecord{}
}

func (p *parkedRecord) toKeep() *rrvb2.StartGuardStatus {
	if len(p.silent) == 0 && len(p.masterIDs) == 0 {
		return nil
	}
	return &rrvb2.StartGuardStatus{SilentPods: p.silent, MasterIDs: p.masterIDs}
}

// keepRecord writes to the status, because an annotation of the set is copied to the pod template. It writes a change
// only, so never for a set without the option. The set is looked after also when that fails: the next look tries again.
func (r *Reconciler) keepRecord(ctx context.Context, instance *rrvb2.RedisReplication, kept *rrvb2.StartGuardStatus) {
	if equality.Semantic.DeepEqual(instance.Status.StartGuard, kept) {
		return
	}
	changed := instance.DeepCopy()
	changed.Status.StartGuard = kept
	if err := r.Status().Patch(ctx, changed, client.MergeFrom(instance)); err != nil {
		log.FromContext(ctx).Error(err, "Could not keep the record of the set, a restart of the operator can lose an alarm")
		return
	}
	instance.Status.StartGuard, instance.ResourceVersion = kept, changed.ResourceVersion
}

// alarmUnguarded names a set that wants the start guard and cannot have it: it can lose its data as without the option.
func (r *Reconciler) alarmUnguarded(ctx context.Context, instance *rrvb2.RedisReplication, key types.NamespacedName) {
	reason := k8sutils.StartGuardRefusal(instance)
	if reason == "" {
		r.unguardedSets.Delete(key)
		return
	}
	now := r.clock()
	if value, found := r.unguardedSets.Load(key); found {
		if last := value.(refusedRecord); last.reason == reason && now.Sub(last.reported) < refusedRepeat {
			return
		}
	}
	r.unguardedSets.Store(key, refusedRecord{reason: reason, reported: now})
	r.warn(ctx, instance, "StartGuardIgnored", fmt.Sprintf("startGuard of %s has no effect: %s", key, reason))
}

func (r *Reconciler) alarmNoMaster(ctx context.Context, instance *rrvb2.RedisReplication, set *redishealer.ParkedSet, record *parkedRecord, now time.Time) {
	gauge := monitoring.RedisReplicationNoMaster.WithLabelValues(instance.Namespace, instance.Name)
	if !set.NoMaster {
		record.since, record.alarmed = time.Time{}, time.Time{}
		gauge.Set(0)
		return
	}
	if record.since.IsZero() {
		record.since = now
	}
	if now.Sub(record.since) < noMasterAlarm {
		return
	}
	gauge.Set(1)
	if record.alarmed.IsZero() || now.Sub(record.alarmed) >= emptyMasterRepeat {
		record.alarmed = now
		r.warn(ctx, instance, "NoMaster", fmt.Sprintf("the set has no master and takes no writes; pods that do not answer and may hold data: %v; "+
			"when they stay silent, an empty pod becomes the master and that data is lost", set.Silent))
	}
}

// alarmTaken compares with the last look at a master, which can be from before a restart of the operator. A master that
// does not continue the last one with data was empty, however it became the master: it was promoted, or it started as
// one because all others were empty too. Each one is reported once. A set that never had data loses none.
func (r *Reconciler) alarmTaken(ctx context.Context, instance *rrvb2.RedisReplication, set *redishealer.ParkedSet, record *parkedRecord) {
	counter := monitoring.RedisReplicationEmptyMasterTaken.WithLabelValues(instance.Namespace, instance.Name) // it starts at 0
	if set.NoMaster {
		record.silent = set.Silent
		return
	}
	var foreign, ids []string
	for _, master := range set.Masters {
		if !master.Continues(record.masterIDs) {
			foreign = append(foreign, master.Pod)
		}
		ids = append(ids, master.IDs...)
		if master.Run != "" {
			ids = append(ids, master.Run)
		}
	}
	if len(record.masterIDs) > 0 && len(foreign) > 0 {
		counter.Inc()
		r.warn(ctx, instance, "EmptyMasterTaken", fmt.Sprintf("%v became the master without the data of the last master: that is lost, "+
			"or the set was emptied on purpose, or the master changed twice while the operator did not look; "+
			"pods that were seen silent before: %v", foreign, record.silent))
	}
	record.silent, record.masterIDs = nil, nil
	if set.MasterHasData {
		slices.Sort(ids)
		record.masterIDs = slices.Compact(ids)
	}
}

func (r *Reconciler) warn(ctx context.Context, instance *rrvb2.RedisReplication, reason, message string) {
	log.FromContext(ctx).Info("ALARM: "+message, "reason", reason)
	if r.Recorder != nil {
		r.Recorder.Event(instance, corev1.EventTypeWarning, reason, message)
	}
}

func (r *Reconciler) restorePriorities(ctx context.Context, instance *rrvb2.RedisReplication, set *redishealer.ParkedSet, record *parkedRecord, now time.Time) {
	if len(set.Unpicked) == 0 {
		record.unpicked = time.Time{}
		return
	}
	if record.unpicked.IsZero() {
		record.unpicked = now
	}
	if now.Sub(record.unpicked) < unpickedLimit {
		return
	}
	for _, pod := range set.Unpicked {
		if err := r.Healer.RestorePriority(ctx, instance, pod); err != nil {
			log.FromContext(ctx).Error(err, "This pod keeps the priority of the start guard", "pod", pod)
		}
	}
}

func (r *Reconciler) forgetParkedSet(key types.NamespacedName) {
	r.parkedSets.Delete(key)
	monitoring.RedisReplicationNoMaster.DeleteLabelValues(key.Namespace, key.Name)
	monitoring.RedisReplicationEmptyMasterTaken.DeleteLabelValues(key.Namespace, key.Name)
}
