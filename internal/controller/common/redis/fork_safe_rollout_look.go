package redis

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/agent/startguard"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// NextRolloutStep (FORK) looks at the set and says what a safe rollout does next. It changes nothing.
func (h *healer) NextRolloutStep(ctx context.Context, rr *rrvb2.RedisReplication, voters *SentinelVoters) (RolloutStep, error) {
	sts, err := h.k8s.AppsV1().StatefulSets(rr.Namespace).Get(ctx, rr.GetStatefulSetName(), metav1.GetOptions{})
	if err != nil {
		return RolloutStep{}, err
	}
	// The revision is that of the template only when the controller of the StatefulSets has seen it.
	if sts.Status.ObservedGeneration != sts.Generation || sts.Status.UpdateRevision == "" {
		return *wait("the StatefulSet was changed just now"), nil
	}
	if sts.Spec.UpdateStrategy.Type != appsv1.OnDeleteStatefulSetStrategyType {
		return *wait("the update strategy of the StatefulSet is not OnDelete"), nil
	}
	view := rolloutView{Size: int(rr.Spec.GetReplicationCounts("replication")), SentinelSize: voters.ExpectedSize}
	pods, err := ownedPods(ctx, h.k8s, sts)
	if err != nil {
		return RolloutStep{}, err
	}
	states, err := h.masters.readSet(ctx, h.k8s, h.redis, rr, pods)
	if err != nil {
		return RolloutStep{}, err
	}
	for _, state := range states {
		view.Pods = append(view.Pods, h.rolloutPod(ctx, state, sts.Status.UpdateRevision, pods))
	}
	if view.SentinelsRolling, err = h.sentinelsRolling(ctx, voters); err != nil {
		return RolloutStep{}, err
	}
	view.Sentinels = h.readRolloutSentinels(ctx, voters, pods)
	return view.next(), nil
}

func (h *healer) rolloutPod(ctx context.Context, state PodState, revision string, pods []corev1.Pod) rolloutPod {
	pod := rolloutPod{
		PodState: state,
		Old:      state.Pod.Labels[appsv1.ControllerRevisionHashLabelKey] != revision,
		Ready:    podReady(&state.Pod),
		Size:     guardedSize(&state.Pod),
		Labeled:  state.Pod.Labels[common.RedisRoleLabelKey] == common.RedisRoleLabelMaster,
		Out:      !state.Read && !state.Busy && h.cannotHoldData(ctx, &state.Pod),
	}
	if upstream := podWithHost(pods, addressHost(state.Upstream)); upstream != nil {
		pod.Follows = upstream.Name
	}
	pod.Broken = h.brokenFor(&pod)
	return pod
}

// brokenFor counts only looks without a break. A restart of the operator begins anew, so it waits longer.
func (h *healer) brokenFor(pod *rolloutPod) time.Duration {
	if pod.Ready && (pod.Read || pod.Busy || pod.Refused || pod.Untrusted) {
		h.broken.Delete(pod.Pod.UID)
		return 0
	}
	since, _ := h.broken.LoadOrStore(pod.Pod.UID, h.clock())
	return h.clock().Sub(since.(time.Time))
}

func podReady(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(condition corev1.PodCondition) bool {
		return condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue
	})
}

// guardedSize returns the size that the start guard of the pod was given, 0 for a pod without it: that one never fits.
func guardedSize(pod *corev1.Pod) int {
	for _, container := range pod.Spec.Containers {
		for _, env := range container.Env {
			if env.Name == startguard.EnvSize {
				size, _ := strconv.Atoi(env.Value)
				return size
			}
		}
	}
	return 0
}

// sentinelsRolling compares the live pods with their StatefulSet.
func (h *healer) sentinelsRolling(ctx context.Context, voters *SentinelVoters) (bool, error) {
	if len(voters.Pods) == 0 {
		return false, nil
	}
	owner := metav1.GetControllerOf(&voters.Pods[0])
	if owner == nil {
		return false, fmt.Errorf("the Sentinel %s has no StatefulSet", voters.Pods[0].Name)
	}
	sts, err := h.k8s.AppsV1().StatefulSets(voters.Pods[0].Namespace).Get(ctx, owner.Name, metav1.GetOptions{})
	if err != nil {
		return false, err
	}
	return sts.Status.ObservedGeneration != sts.Generation || int(ptr.Deref(sts.Spec.Replicas, 1)) != voters.ExpectedSize ||
		slices.ContainsFunc(voters.Pods, func(pod corev1.Pod) bool {
			return pod.DeletionTimestamp != nil || pod.Labels[appsv1.ControllerRevisionHashLabelKey] != sts.Status.UpdateRevision
		}), nil
}

// readRolloutSentinels asks all at once. One that does not answer in time is not Read.
func (h *healer) readRolloutSentinels(ctx context.Context, voters *SentinelVoters, pods []corev1.Pod) []rolloutSentinel {
	ctx, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	refs := h.sentinelsOf(voters)
	asks := make([]func(context.Context) (rolloutSentinel, error), len(refs))
	for i, ref := range refs {
		asks[i] = func(ctx context.Context) (rolloutSentinel, error) {
			return readRolloutSentinel(ctx, ref.Service, voters.Group, pods)
		}
	}
	sentinels := make([]rolloutSentinel, len(refs))
	for i, answer := range askAll(ctx, asks) {
		if answer.err == nil {
			sentinels[i] = answer.value
		}
		sentinels[i].Name = refs[i].Pod
	}
	return sentinels
}

func readRolloutSentinel(ctx context.Context, service redis.Service, group string, pods []corev1.Pod) (rolloutSentinel, error) {
	info, err := service.GetInfoSentinel(ctx)
	if err != nil {
		return rolloutSentinel{}, err
	}
	fields, err := service.SentinelMaster(ctx, group)
	if err != nil {
		return rolloutSentinel{}, err
	}
	replicas, err := service.SentinelReplicaStates(ctx, group)
	if err != nil {
		return rolloutSentinel{}, err
	}
	sentinel := rolloutSentinel{Read: true, Tilt: info != nil && info.Tilt, Healthy: fields["flags"] == "master", RunIDs: reachedRuns(replicas, pods)}
	if master := podWithHost(pods, addressHost(fields["ip"])); master != nil {
		sentinel.Master = master.Name
		sentinel.RunIDs[master.Name] = fields["runid"]
	}
	for i := range pods {
		if tracksPod(replicas, &pods[i]) {
			sentinel.Up = append(sentinel.Up, pods[i].Name)
		}
	}
	return sentinel, nil
}

// reachedRuns returns by pod the process that a Sentinel has reached last.
func reachedRuns(replicas []redis.SentinelReplicaState, pods []corev1.Pod) map[string]string {
	runs := map[string]string{}
	for _, replica := range replicas {
		if pod := podWithHost(pods, replica.Host); pod != nil && !replica.Down {
			runs[pod.Name] = replica.RunID
		}
	}
	return runs
}

// RenewPod (FORK) deletes the pod of the step. Kubernetes refuses that when the pod is another one by now.
func (h *healer) RenewPod(ctx context.Context, rr *rrvb2.RedisReplication, step RolloutStep) error {
	err := h.k8s.CoreV1().Pods(rr.Namespace).Delete(ctx, step.Pod, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: ptr.To(step.UID + "-other")},
	})
	if err == nil {
		h.broken.Delete(step.UID)
	}
	return err
}

// MoveMaster (FORK) asks one Sentinel for a failover, never a second one: when it refuses or does not answer, the caller
// waits. HoldFailovers comes before it.
func (h *healer) MoveMaster(ctx context.Context, voters *SentinelVoters) error {
	refs := h.sentinelsOf(voters)
	if len(refs) == 0 {
		return fmt.Errorf("no Sentinel can be asked for a failover")
	}
	ctx, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	err := askAll(ctx, []func(context.Context) (struct{}, error){func(ctx context.Context) (struct{}, error) {
		return struct{}{}, refs[0].Service.SentinelFailover(ctx, voters.Group)
	}})[0].err
	if err != nil {
		return fmt.Errorf("the Sentinel %s: %w", refs[0].Pod, err)
	}
	return nil
}

// failsTrust is true when one side does not know the CA of the other.
func failsTrust(err error) bool {
	return err != nil && (strings.Contains(err.Error(), "x509: certificate signed by unknown authority") ||
		strings.Contains(err.Error(), "tls: unknown certificate authority"))
}

// refusesLogin is true for a server that runs and does not accept the password.
func refusesLogin(err error) bool {
	if err == nil {
		return false
	}
	answer := strings.TrimPrefix(err.Error(), "-")
	return slices.ContainsFunc([]string{"NOAUTH", "WRONGPASS", "NOPERM", "ERR invalid password", "ERR AUTH"}, func(prefix string) bool {
		return strings.HasPrefix(answer, prefix)
	})
}
