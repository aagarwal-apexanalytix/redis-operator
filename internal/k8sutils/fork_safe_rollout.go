package k8sutils

import (
	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	appsv1 "k8s.io/api/apps/v1"
)

// HasSafeRollout (FORK) reports whether the operator renews the pods of the set itself.
func HasSafeRollout(cr *rrvb2.RedisReplication) bool {
	return cr.Spec.StartGuard != nil && cr.Spec.StartGuard.SafeRollout && SafeRolloutRefusal(cr) == ""
}

// SafeRolloutRefusal (FORK) says why a set that wants the safe rollout cannot have it, "" when it can or does not want it.
func SafeRolloutRefusal(cr *rrvb2.RedisReplication) string {
	if cr.Spec.StartGuard == nil || !cr.Spec.StartGuard.SafeRollout {
		return ""
	}
	switch {
	case StartGuardRefusal(cr) != "":
		return "it needs the start guard, and " + StartGuardRefusal(cr)
	case cr.EnableSentinel():
		return "the Sentinels are in spec.sentinel, and it needs a RedisSentinel of its own"
	case HasOwnStrategy(cr):
		return "the set has an updateStrategy of its own"
	}
	return ""
}

// HasOwnStrategy (FORK) reports whether the set names an update strategy. That one is never changed.
func HasOwnStrategy(cr *rrvb2.RedisReplication) bool {
	strategy := cr.Spec.KubernetesConfig.UpdateStrategy
	return strategy.Type != "" || strategy.RollingUpdate != nil
}

// rolloutStrategy goes into the StatefulSet together with the template, in one write. held keeps the pods when the
// option was turned off before every pod was renewed.
func rolloutStrategy(cr *rrvb2.RedisReplication) appsv1.StatefulSetUpdateStrategy {
	if HasSafeRollout(cr) || cr.Status.RolloutHeld && !HasOwnStrategy(cr) {
		return appsv1.StatefulSetUpdateStrategy{Type: appsv1.OnDeleteStatefulSetStrategyType}
	}
	return cr.Spec.KubernetesConfig.UpdateStrategy
}
