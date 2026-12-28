package redisreplication

import (
	"context"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	appsv1 "k8s.io/api/apps/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

// readyPodsChanged (FORK) wakes the controller when a pod is lost or comes back, and for nothing else.
var readyPodsChanged = predicate.Funcs{
	CreateFunc:  func(event.CreateEvent) bool { return false },
	DeleteFunc:  func(event.DeleteEvent) bool { return false },
	GenericFunc: func(event.GenericEvent) bool { return false },
	UpdateFunc: func(e event.UpdateEvent) bool {
		before, ok := e.ObjectOld.(*appsv1.StatefulSet)
		after, okAfter := e.ObjectNew.(*appsv1.StatefulSet)
		return ok && okAfter && before.Status.ReadyReplicas != after.Status.ReadyReplicas
	},
}

// watchMaster (FORK) comes before all other steps: they wait for Sentinel or for pods that do not answer. A
// failure must not stop them.
func (r *Reconciler) watchMaster(ctx context.Context, instance *rrvb2.RedisReplication) (time.Duration, bool) {
	voters, err := r.linkedSentinelVoters(ctx, instance)
	if err != nil || voters == nil {
		return 0, false
	}
	again, skip, err := r.Healer.WatchMaster(ctx, instance, voters)
	if err != nil {
		log.FromContext(ctx).Error(err, "Could not look at the master")
	}
	return again, skip
}

// sooner returns the result with the next pass not later than again.
func sooner(result ctrl.Result, again time.Duration) ctrl.Result {
	if again > 0 && (result.RequeueAfter == 0 || result.RequeueAfter > again) {
		result.RequeueAfter = again
	}
	return result
}
