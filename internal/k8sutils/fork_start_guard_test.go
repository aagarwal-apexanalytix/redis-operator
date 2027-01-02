package k8sutils

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	common "github.com/OT-CONTAINER-KIT/redis-operator/api/common/v1beta2"
	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/envs"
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

func withInitConfig(t *testing.T) {
	t.Helper()
	before := features.Enabled(features.GenerateConfigInInitContainer)
	set := func(on bool) {
		require.NoError(t, features.MutableFeatureGate.SetFromMap(map[string]bool{string(features.GenerateConfigInInitContainer): on}))
	}
	set(true)
	t.Cleanup(func() { set(before) })
}

func TestStartGuardEnv(t *testing.T) {
	withInitConfig(t)
	for _, tt := range []struct {
		name   string
		change func(*rrvb2.RedisReplicationSpec)
		want   int
	}{
		{"on", func(*rrvb2.RedisReplicationSpec) {}, 6},
		{"off by default", func(s *rrvb2.RedisReplicationSpec) { s.StartGuard = nil }, 0},
		{"one pod", func(s *rrvb2.RedisReplicationSpec) { s.Size = ptr.To(int32(1)) }, 0},
		{"a tight probe", func(s *rrvb2.RedisReplicationSpec) { s.LivenessProbe.FailureThreshold = 2 }, 0},
		{"no probe", func(s *rrvb2.RedisReplicationSpec) { s.LivenessProbe = nil }, 6},
		{"a probe without times", func(s *rrvb2.RedisReplicationSpec) { s.LivenessProbe = &corev1.Probe{TimeoutSeconds: 3} }, 6},
		{"own times, the rest of Kubernetes is too short", func(s *rrvb2.RedisReplicationSpec) { s.LivenessProbe = &corev1.Probe{PeriodSeconds: 5} }, 0},
		{"half a password", func(s *rrvb2.RedisReplicationSpec) {
			s.StartGuard.SentinelPasswordSecret = &common.ExistingPasswordSecret{Name: ptr.To("s")}
		}, 0},
		{"with a password", func(s *rrvb2.RedisReplicationSpec) {
			s.StartGuard.SentinelPasswordSecret = &common.ExistingPasswordSecret{Name: ptr.To("s"), Key: ptr.To("k")}
		}, 7},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cr := guardedSet(tt.change)
			assert.Len(t, startGuardEnv(context.Background(), cr), tt.want)
			assert.Equal(t, tt.want == 0 && cr.Spec.StartGuard != nil, StartGuardRefusal(cr) != "", "a refusal has a reason")
		})
	}
}

func TestStartGuardGivesLivenessTimes(t *testing.T) {
	withInitConfig(t)
	liveness := func(probe *corev1.Probe, guard bool) *corev1.Probe {
		cr := guardedSet(func(s *rrvb2.RedisReplicationSpec) {
			s.LivenessProbe = probe
			if !guard {
				s.StartGuard = nil
			}
		})
		before := probe.DeepCopy()
		params := generateRedisReplicationContainerParams(context.Background(), cr, nil)
		assert.Equal(t, before, cr.Spec.LivenessProbe, "the set itself is not changed")
		return params.LivenessProbe
	}
	fixed := &corev1.Probe{InitialDelaySeconds: 10, PeriodSeconds: 10, TimeoutSeconds: 5, FailureThreshold: 5}
	own := &corev1.Probe{InitialDelaySeconds: 30, PeriodSeconds: 20, FailureThreshold: 4}
	assert.Equal(t, fixed, liveness(nil, true))
	assert.Equal(t, fixed, liveness(&corev1.Probe{}, true))
	assert.Equal(t, own, liveness(own.DeepCopy(), true), "own times stay")
	assert.Nil(t, liveness(nil, false), "without the option nothing changes")
	assert.GreaterOrEqual(t, killedAfter(fixed), int32(startGuardSeconds))
}

// The containers of a set of three pods as they were before the start guard existed.
const templateBefore = `[
{"name": "r",
 "command": ["redis-server"], "args": ["/etc/redis/redis.conf"],
 "env": [
  {"name": "ANNOUNCE_HOSTNAMES", "value": "no"},
  {"name": "REDIS_ADDR", "value": "redis://localhost:6379"},
  {"name": "REDIS_PORT", "value": "6379"},
  {"name": "RESOLVE_HOSTNAMES", "value": "no"},
  {"name": "SERVER_MODE", "value": "replication"},
  {"name": "SETUP_MODE", "value": "replication"}],
 "resources": {},
 "volumeMounts": [{"name": "config", "mountPath": "/etc/redis"}],
 "livenessProbe": {"initialDelaySeconds": 10, "periodSeconds": 10, "failureThreshold": 5, "exec": {"command": PROBE}},
 "readinessProbe": {"exec": {"command": PROBE}}},
{"name": "init-config", "image": "IMAGE", "imagePullPolicy": "IfNotPresent",
 "command": ["/operator", "agent"], "args": ["bootstrap"],
 "env": [
  {"name": "ANNOUNCE_HOSTNAMES", "value": "no"},
  {"name": "REDIS_ADDR", "value": "redis://localhost:6379"},
  {"name": "REDIS_PORT", "value": "6379"},
  {"name": "RESOLVE_HOSTNAMES", "value": "no"},
  {"name": "SERVER_MODE", "value": "replication"},
  {"name": "SETUP_MODE", "value": "replication"}],
 "resources": {},
 "volumeMounts": [{"name": "config", "mountPath": "/etc/redis"}]}
]`

const probeBefore = `["sh", "-ec", "if [ -n \"${REDISCLI_AUTH:-}\" ]; then REDISCLI_AUTH=\"$(printf %s \"$REDISCLI_AUTH\" | tr -d '\\r\\n')\"; ` +
	`export REDISCLI_AUTH; fi\nRESP=\"$(redis-cli -h $(hostname) -p ${REDIS_PORT} ping)\"\n[ \"$RESP\" = \"PONG\" ]"]`

// An update of the operator, or another size, must not make the pods of a set without the option differ from their
// template: that would restart them, or leave held ones behind.
func TestWithoutStartGuardTheTemplateStays(t *testing.T) {
	withInitConfig(t)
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
	got, err := json.Marshal(containers(three))
	require.NoError(t, err)
	assert.JSONEq(t, strings.NewReplacer("PROBE", probeBefore, "IMAGE", envs.GetInitContainerImage()).Replace(templateBefore), string(got))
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
