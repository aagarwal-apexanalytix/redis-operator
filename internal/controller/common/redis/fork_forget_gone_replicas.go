package redis

import (
	"context"
	"fmt"
	"slices"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	redisSetupTypeLabel = "redis_setup_type"
	// goneReplicaGrace is how long a replica without a pod must be down before a Sentinel forgets it.
	goneReplicaGrace = 60 * time.Second
	// forgetAgainAfter keeps a Sentinel that lists the same entry again from being reset on every pass.
	forgetAgainAfter = time.Hour
)

type sentinelView struct {
	service  redis.Service
	pod      string
	replicas []redis.SentinelReplicaState
}

// SentinelForgetGoneReplicas (FORK) removes entries that no longer belong to the set, such as the old
// address of a replaced pod. Sentinel never drops a replica by itself; only SENTINEL RESET does, and
// it also drops the good entries for some seconds. So one call resets at most one Sentinel, and only
// while every Sentinel agrees on a healthy master and tracks every pod of the set. The next call checks
// that again, which is the check between two Sentinels. Anything unreadable means: change nothing.
//
// It returns the entries that a reset cannot remove: they answer, do not belong to the set and are
// connected to its master, which would report them again. A person has to look at those. The result is
// nil when the entries were not checked, and empty when they were and there is none.
func (h *healer) SentinelForgetGoneReplicas(ctx context.Context, rs *rsvb2.RedisSentinel, rr *rrvb2.RedisReplication) ([]string, error) {
	logger := log.FromContext(ctx)
	pods, err := PodsOfStatefulSet(ctx, h.k8s, rr.Namespace, rr.RedisStatefulSet())
	if err != nil {
		return nil, fmt.Errorf("pods of %s: %w", rr.RedisStatefulSet(), err)
	}
	if !allReady(pods, int(rr.Spec.GetReplicationCounts("replication"))) {
		logger.Info("Not checking the entries of the Sentinels: a pod of the set is missing or not ready", "statefulset", rr.RedisStatefulSet())
		return nil, nil
	}
	views, unsettled, err := h.settledSentinels(ctx, rs, pods)
	if err != nil {
		return nil, err
	}
	if unsettled != "" {
		logger.Info("Not checking the entries of the Sentinels: they are not settled", "reason", unsettled)
		return nil, nil
	}

	stale, connected, err := h.staleEntries(ctx, pods, views)
	if err != nil {
		return nil, err
	}
	for _, entry := range stale {
		if slices.Contains(connected, entry.host) || !h.mayForget(rs, entry) {
			continue
		}
		logger.Info("WARNING: resetting a Sentinel that lists an entry that no longer belongs to this set", "sentinel", entry.view.pod, "entry", entry.host)
		if err := entry.view.service.SentinelReset(ctx, rs.Spec.RedisSentinelConfig.MasterGroupName); err != nil {
			h.forgotten.Delete(forgetKey(rs, entry))
			return connected, err
		}
		return connected, nil
	}
	return connected, nil
}

type staleEntry struct {
	view sentinelView
	host string
}

// staleEntries returns the entries to forget, those that are down first, and the hosts of the entries
// that are connected to the master of the set although they do not belong to it.
func (h *healer) staleEntries(ctx context.Context, pods []corev1.Pod, views []sentinelView) ([]staleEntry, []string, error) {
	var down, answering []staleEntry
	connected := []string{}
	foreign := map[string]bool{}
	for _, view := range views {
		for _, replica := range view.replicas {
			entry := staleEntry{view: view, host: replica.Host}
			if podWithHost(pods, replica.Host) != nil {
				continue
			}
			if replica.Down {
				if replica.DownFor >= goneReplicaGrace {
					down = append(down, entry)
				}
				continue
			}
			if _, known := foreign[replica.Host]; !known {
				isForeign, err := h.managedElsewhere(ctx, replica.Host)
				if err != nil {
					return nil, nil, err
				}
				foreign[replica.Host] = isForeign
			}
			switch {
			case !foreign[replica.Host]:
			case replica.MasterHost != "" && podWithHost(pods, replica.MasterHost) != nil:
				if !slices.Contains(connected, replica.Host) {
					connected = append(connected, replica.Host)
				}
			default:
				answering = append(answering, entry)
			}
		}
	}
	return append(down, answering...), connected, nil
}

func forgetKey(rs *rsvb2.RedisSentinel, entry staleEntry) string {
	return rs.Namespace + "/" + entry.view.pod + "/" + entry.host
}

// mayForget records the reset and refuses the same entry on the same Sentinel for forgetAgainAfter.
func (h *healer) mayForget(rs *rsvb2.RedisSentinel, entry staleEntry) bool {
	now := time.Now()
	h.forgotten.Range(func(key, at any) bool {
		if now.Sub(at.(time.Time)) >= forgetAgainAfter {
			h.forgotten.Delete(key)
		}
		return true
	})
	_, recent := h.forgotten.LoadOrStore(forgetKey(rs, entry), now)
	return !recent
}

// settledSentinels reads every Sentinel. It returns a reason unless all of them run, name the same
// master pod, flag it as nothing but "master", know each other and track all other pods of the set.
func (h *healer) settledSentinels(ctx context.Context, rs *rsvb2.RedisSentinel, pods []corev1.Pod) ([]sentinelView, string, error) {
	group, want := rs.Spec.RedisSentinelConfig.MasterGroupName, int(rs.Spec.GetSentinelCounts("sentinel"))
	sentinels, err := PodsOfStatefulSet(ctx, h.k8s, rs.Namespace, rs.GetStatefulSetName())
	if err != nil {
		return nil, "", fmt.Errorf("pods of %s: %w", rs.GetStatefulSetName(), err)
	}
	if !allReady(sentinels, want) {
		return nil, "a Sentinel pod is missing or not ready", nil
	}
	unsettled, masterPod := "", ""
	var views []sentinelView
	err = forEachSentinelPod(ctx, h.k8s, h.redis, rs, func(pod *corev1.Pod, sentinel redis.Service) error {
		fields, err := sentinel.SentinelMaster(ctx, group)
		if err != nil {
			return err
		}
		master := podWithHost(pods, addressHost(fields["ip"]))
		if master == nil || fields["flags"] != "master" ||
			(masterPod != "" && masterPod != master.Name) {
			unsettled = "the Sentinels do not agree on a healthy master"
			return nil
		}
		masterPod = master.Name
		peers, err := sentinel.SentinelPeerStates(ctx, group)
		if err != nil {
			return err
		}
		for i := range sentinels {
			if sentinels[i].Name != pod.Name && !tracksPod(peers, &sentinels[i]) {
				unsettled = "a Sentinel does not know every other Sentinel"
			}
		}
		replicas, err := sentinel.SentinelReplicaStates(ctx, group)
		if err != nil {
			return err
		}
		for i := range pods {
			if pods[i].Name != master.Name && !tracksPod(replicas, &pods[i]) {
				unsettled = "a Sentinel does not track every pod of the set"
			}
		}
		views = append(views, sentinelView{service: sentinel, pod: pod.Name, replicas: replicas})
		return nil
	})
	if err == nil && unsettled == "" && len(views) != want {
		unsettled = "a Sentinel was not read"
	}
	return views, unsettled, err
}

// managedElsewhere reports whether a Redis pod outside the set has the address. Other replicas that
// answer, such as a reader that is not managed here, are left alone. An operator that may not list
// pods in all namespaces cannot tell, so it leaves the entry too.
func (h *healer) managedElsewhere(ctx context.Context, host string) (bool, error) {
	// status.podIP selects by the first address only. When it finds no pod, host can be the second one.
	for _, options := range []metav1.ListOptions{
		{FieldSelector: fields.OneTermEqualSelector("status.podIP", host).String()},
		{LabelSelector: redisSetupTypeLabel},
	} {
		pods, err := h.k8s.CoreV1().Pods(metav1.NamespaceAll).List(ctx, options)
		if apierrors.IsForbidden(err) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("look up the pod of a tracked replica: %w", err)
		}
		found := false
		for i := range pods.Items {
			pod := &pods.Items[i]
			if !isSentinelReachable(pod) || podWithHost([]corev1.Pod{*pod}, host) == nil {
				continue
			}
			found = true
			if !pod.Spec.HostNetwork && pod.Labels[redisSetupTypeLabel] != "" {
				return true, nil
			}
		}
		if found {
			return false, nil
		}
	}
	return false, nil
}

func allReady(pods []corev1.Pod, want int) bool {
	return len(pods) == want && !slices.ContainsFunc(pods, func(pod corev1.Pod) bool {
		return !isSentinelReachable(&pod) || !slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
		})
	})
}

func podWithHost(pods []corev1.Pod, host string) *corev1.Pod {
	for i := range pods {
		if slices.ContainsFunc(podAliases(pods[i].Namespace, &pods[i]), func(alias string) bool { return addressHost(alias) == host }) {
			return &pods[i]
		}
	}
	return nil
}

func tracksPod(replicas []redis.SentinelReplicaState, pod *corev1.Pod) bool {
	return slices.ContainsFunc(replicas, func(replica redis.SentinelReplicaState) bool {
		return !replica.Down && podWithHost([]corev1.Pod{*pod}, replica.Host) != nil
	})
}
