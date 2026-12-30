package k8sutils

import (
	"cmp"
	"context"
	"path"
	"strconv"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/agent/startguard"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/features"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	startGuardBinary = "operator"
	// startGuardSeconds is how long a pod may stay without Redis before the liveness probe must not kill it: the
	// longest wait of the start program and its questions, with a reserve.
	startGuardSeconds = 40
)

// startGuardEnv (FORK) returns the environment of the start guard, nil when the set does not have it.
func startGuardEnv(ctx context.Context, cr *rrvb2.RedisReplication) []corev1.EnvVar {
	guard := cr.Spec.StartGuard
	if guard == nil {
		return nil
	}
	if reason := StartGuardRefusal(cr); reason != "" {
		log.FromContext(ctx).Info("the start guard is ignored", "reason", reason)
		return nil
	}
	env := []corev1.EnvVar{
		{Name: startguard.EnvSize, Value: strconv.Itoa(int(*cr.Spec.Size))},
		{Name: startguard.EnvSentinelService, Value: guard.SentinelService},
		{Name: startguard.EnvSentinelGroup, Value: guard.MasterGroupName},
		{Name: startguard.EnvSentinelTLS, Value: strconv.FormatBool(guard.SentinelTLS)},
		{Name: startguard.EnvDownAfter, Value: guard.DownAfterMilliseconds},
		{Name: startguard.EnvFailoverTimeout, Value: guard.FailoverTimeout},
	}
	if secret := guard.SentinelPasswordSecret; secret != nil {
		env = append(env, corev1.EnvVar{Name: startguard.EnvSentinelPassword, ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: *secret.Name}, Key: *secret.Key},
		}})
	}
	return env
}

// HasStartGuard (FORK) reports whether the pods of the set start through the guard.
func HasStartGuard(cr *rrvb2.RedisReplication) bool {
	return cr.Spec.StartGuard != nil && StartGuardRefusal(cr) == ""
}

// StartGuardRefusal (FORK) says why a set that wants the start guard cannot have it, "" when it can or does not want it.
func StartGuardRefusal(cr *rrvb2.RedisReplication) string {
	if cr.Spec.StartGuard == nil {
		return ""
	}
	secret := cr.Spec.StartGuard.SentinelPasswordSecret
	switch {
	case !features.Enabled(features.GenerateConfigInInitContainer):
		return "the feature GenerateConfigInInitContainer is off"
	case storageHasVolumeClaimTemplate(cr.Spec.Storage):
		return "the set has a volume claim"
	case ptr.Deref(cr.Spec.Size, 0) < 2:
		return "the set has one pod"
	case secret != nil && (ptr.Deref(secret.Name, "") == "" || ptr.Deref(secret.Key, "") == ""):
		return "the secret of the Sentinels has no name or no key"
	case killedAfter(guardedLiveness(cr.Spec.LivenessProbe)) < startGuardSeconds:
		return "the liveness probe kills a pod that waits " + strconv.Itoa(startGuardSeconds) + " seconds"
	}
	return ""
}

// guardedLiveness gives a probe without own times fixed ones: those of Kubernetes kill a pod that still waits for its
// answers. Own times stay as they are. The probe of the set itself is not changed.
func guardedLiveness(probe *corev1.Probe) *corev1.Probe {
	if probe == nil {
		probe = &corev1.Probe{}
	}
	if probe.InitialDelaySeconds != 0 || probe.PeriodSeconds != 0 || probe.FailureThreshold != 0 {
		return probe
	}
	probe = probe.DeepCopy()
	probe.InitialDelaySeconds, probe.PeriodSeconds, probe.FailureThreshold = 10, 10, 5
	if probe.TimeoutSeconds == 0 {
		probe.TimeoutSeconds = 5
	}
	return probe
}

// killedAfter returns the seconds after which the probe kills a pod that never answers, at the earliest. Times that
// are not set have the values of Kubernetes.
func killedAfter(probe *corev1.Probe) int32 {
	period, failures := cmp.Or(probe.PeriodSeconds, 10), cmp.Or(probe.FailureThreshold, 3)
	return probe.InitialDelaySeconds + period*(failures-1)
}

// guardStart lets the container start Redis through the start program.
func guardStart(redis *corev1.Container, env []corev1.EnvVar, dir string) {
	if len(env) == 0 || len(redis.Command) != 1 || len(redis.Args) != 1 {
		return
	}
	redis.Args = []string{"agent", "start-guard", "run", redis.Args[0], redis.Command[0]}
	redis.Command = []string{path.Join(dir, startGuardBinary)}
	redis.Env = append(redis.Env, env...)
}

// startGuardInstaller copies the program to the volume that the Redis container shares with the init containers.
func startGuardInstaller(config InitConfig, like corev1.Container) corev1.Container {
	return corev1.Container{
		Name:            "install-start-guard",
		Image:           config.InitContainer.Image,
		ImagePullPolicy: config.InitContainer.ImagePullPolicy,
		Command:         []string{"/operator", "agent"},
		Args:            []string{"start-guard", "install", path.Join(config.VolumeMount.MountPath, startGuardBinary)},
		VolumeMounts:    []corev1.VolumeMount{config.VolumeMount},
		Resources:       like.Resources,
		SecurityContext: like.SecurityContext,
	}
}
