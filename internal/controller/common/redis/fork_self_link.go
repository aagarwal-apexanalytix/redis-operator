package redis

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/k8sutils"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// endSelfLink (FORK) makes the elected master a master again when it follows itself. A Sentinel that lists the pod
// that it promotes twice tells the second entry, so the same pod, to replicate from the first. Then the set has no
// master with data, until the Sentinels give the pod up: 20 s after downAfterMilliseconds. Meanwhile the lost master
// can be back without data, and a replica that is linked to its name copies that.
//
// The Sentinel does it once more when its failover ends, so there is no limit. One look is enough, but it is
// repeated right before the command. It returns whether the command was sent.
func (h *healer) endSelfLink(ctx context.Context, req failoverRequest, masters []map[string]string, states []PodState) (bool, error) {
	if req.selfLinked(masters, states) == nil {
		return false, nil
	}
	states, err := h.masters.readSet(ctx, h.k8s, h.redis, req.rr, req.pods)
	if err != nil {
		return false, err
	}
	state := req.selfLinked(req.masters(ctx), states)
	if state == nil {
		return false, nil
	}
	password, err := GetPassword(ctx, h.k8s, req.rr.Namespace, req.rr.Spec.KubernetesConfig.ExistingPasswordSecret)
	if err != nil {
		return false, err
	}
	conn, err := createConnectionInfo(ctx, state.Pod, password, req.rr.Spec.TLS, h.k8s, req.rr.Namespace, "6379")
	if err != nil {
		return false, err
	}
	log.FromContext(ctx).Info("WARNING: the elected master follows itself, making it a master again", "pod", state.Pod.Name, "upstream", state.Upstream)
	limited, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	return true, h.redis.Connect(conn).StopReplication(limited)
}

// selfLinked returns the elected pod when it holds keys and follows itself, by address or by name. A failover away
// from this pod must not be disturbed: two pods would be masters, and the writes to this one would be lost. One that
// is still open for the former address does not count, it is the one that promoted this pod.
func (req *failoverRequest) selfLinked(masters []map[string]string, states []PodState) *PodState {
	pod := electedPod(masters, req.pods, req.size)
	if pod == nil {
		return nil
	}
	at := slices.IndexFunc(states, func(state PodState) bool { return state.Pod.Name == pod.Name })
	if at < 0 {
		return nil
	}
	state, members := &states[at], k8sutils.RedisReplicationMembersOf(req.rr, req.pods)
	if !state.Read || state.Master || state.Keys == 0 || members.PodOf(state.Upstream) != pod.Name {
		return nil
	}
	if slices.ContainsFunc(masters, func(fields map[string]string) bool { return leavesPod(fields, pod) }) {
		return nil
	}
	return state
}

// leavesPod reports whether the Sentinel names the pod and runs a failover or can start one.
func leavesPod(fields map[string]string, pod *corev1.Pod) bool {
	return podWithHost([]corev1.Pod{*pod}, addressHost(fields["ip"])) != nil &&
		(redis.SentinelFailoverInProgress(fields) || slices.Contains(strings.Split(fields["flags"], ","), "o_down"))
}

// promotedHost is a field of this operator in the answer of a Sentinel, see addPromoted.
const promotedHost = "promoted-host"

// addPromoted asks each Sentinel that has promoted a pod for the address of that pod. Until its failover ends, with
// a replica on a lost node only after the failover timeout, SENTINEL MASTER has the new epoch but the former address.
// No answer changes nothing.
func (req *failoverRequest) addPromoted(ctx context.Context, answers []answer[map[string]string]) {
	asks := make([]func(context.Context) (string, error), len(answers))
	for i, answer := range answers {
		if state := answer.value["failover-state"]; answer.err == nil && (state == "reconf_slaves" || state == "update_config") {
			asks[i] = func(ctx context.Context) (string, error) {
				return req.sentinels[i].Service.SentinelMasterHost(ctx, req.group)
			}
		}
	}
	for i, promoted := range askAll(ctx, asks) {
		if promoted.err == nil {
			answers[i].value = maps.Clone(answers[i].value)
			answers[i].value[promotedHost] = promoted.value
		}
	}
}

// electedPod returns the pod that a majority of all Sentinels names in the newest epoch, by address or by name. One
// that promoted a pod names that pod.
func electedPod(masters []map[string]string, pods []corev1.Pod, size int) *corev1.Pod {
	var newest uint64
	for _, fields := range masters {
		newest = max(newest, configEpoch(fields))
	}
	votes := map[string]int{}
	for _, fields := range masters {
		pod := podWithHost(pods, addressHost(cmp.Or(fields[promotedHost], fields["ip"])))
		if pod == nil || configEpoch(fields) != newest {
			continue
		}
		votes[pod.Name]++
		if votes[pod.Name] >= size/2+1 {
			return pod
		}
	}
	return nil
}

func configEpoch(fields map[string]string) uint64 {
	epoch, _ := strconv.ParseUint(fields["config-epoch"], 10, 64)
	return epoch
}
