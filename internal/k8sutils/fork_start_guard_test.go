package k8sutils

import (
	"context"
	"testing"

	common "github.com/OT-CONTAINER-KIT/redis-operator/api/common/v1beta2"
	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/features"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
)

func guardedSet(change func(*rrvb2.RedisReplicationSpec)) *rrvb2.RedisReplication {
	cr := &rrvb2.RedisReplication{}
	cr.Spec.Size = ptr.To(int32(3))
	cr.Spec.LivenessProbe = &corev1.Probe{InitialDelaySeconds: 10, PeriodSeconds: 10, FailureThreshold: 5}
	cr.Spec.StartGuard = &rrvb2.StartGuard{SentinelService: "sentinels", MasterGroupName: "g"}
	change(&cr.Spec)
	return cr
}

func TestStartGuardEnv(t *testing.T) {
	before := features.Enabled(features.GenerateConfigInInitContainer)
	set := func(on bool) {
		require.NoError(t, features.MutableFeatureGate.SetFromMap(map[string]bool{string(features.GenerateConfigInInitContainer): on}))
	}
	set(true)
	t.Cleanup(func() { set(before) })
	for _, tt := range []struct {
		name   string
		change func(*rrvb2.RedisReplicationSpec)
		want   int
	}{
		{"on", func(*rrvb2.RedisReplicationSpec) {}, 6},
		{"off by default", func(s *rrvb2.RedisReplicationSpec) { s.StartGuard = nil }, 0},
		{"one pod", func(s *rrvb2.RedisReplicationSpec) { s.Size = ptr.To(int32(1)) }, 0},
		{"a tight probe", func(s *rrvb2.RedisReplicationSpec) { s.LivenessProbe.FailureThreshold = 2 }, 0},
		{"with a password", func(s *rrvb2.RedisReplicationSpec) {
			s.StartGuard.SentinelPasswordSecret = &common.ExistingPasswordSecret{Name: ptr.To("s"), Key: ptr.To("k")}
		}, 7},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Len(t, startGuardEnv(context.Background(), guardedSet(tt.change)), tt.want)
		})
	}
}

// An update of the operator, or another size, must not make the pods of a set without the option differ from their
// template: that would restart them, or leave held ones behind.
func TestWithoutStartGuardTheTemplateStays(t *testing.T) {
	params := func(size int32, guard *rrvb2.StartGuard) containerParameters {
		return generateRedisReplicationContainerParams(context.Background(), guardedSet(func(s *rrvb2.RedisReplicationSpec) {
			s.Size, s.StartGuard = ptr.To(size), guard
		}), nil)
	}
	three, five := params(3, nil), params(5, nil)
	assert.Equal(t, three, five)
	containers := func(p containerParameters) []corev1.Container {
		return append(generateContainerDef("r", p, false, false, false, nil, nil, nil, nil),
			generateInitContainerDef("replication", "r", initContainerParameters{}, nil, nil, p, nil)...)
	}
	for _, container := range containers(three) {
		assert.NotContains(t, container.Command, "/etc/redis/operator")
		assert.NotEqual(t, "install-start-guard", container.Name)
		for _, env := range container.Env {
			assert.NotContains(t, env.Name, "START_GUARD")
		}
	}
}

func TestGuardStart(t *testing.T) {
	plain := corev1.Container{Command: []string{"redis-server"}, Args: []string{"/etc/redis/redis.conf"}}
	guarded := *plain.DeepCopy()
	guardStart(&guarded, nil, "/etc/redis")
	assert.Equal(t, plain, guarded, "without the option nothing changes")

	guardStart(&guarded, []corev1.EnvVar{{Name: "A"}}, "/etc/redis")
	assert.Equal(t, []string{"/etc/redis/operator"}, guarded.Command)
	assert.Equal(t, []string{"agent", "start-guard", "run", "/etc/redis/redis.conf", "redis-server"}, guarded.Args)
}
