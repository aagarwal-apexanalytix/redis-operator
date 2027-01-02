package redis

import (
	"context"
	"net"
	"path"
	"slices"
	"strings"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/agent/startguard"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/envs"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/k8sutils"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	dataDir = "/data"
	// leadLimit bounds the promotion of a parked pod, with its waits for the Sentinels.
	leadLimit = 40 * time.Second
)

// ParkedSet (FORK) is what a look at a set with the start guard finds.
type ParkedSet struct {
	// NoMaster is set when no pod that answers is a master. Silent are the pods that do not answer and can hold data.
	NoMaster bool
	Silent   []string
	// Promotable is set when it is proven that no pod holds data. Out are the pods that do not run.
	Promotable bool
	Out        []string
	Masters    []Master
	// MasterHasData is set when a master has keys.
	MasterHasData bool
	// Unpicked are replicas with a full copy that still have the priority of the start guard.
	Unpicked []string
}

// Master is a pod that leads, with its replication ids and the id of its process.
type Master struct {
	Pod string
	IDs []string
	Run string
}

// Continues tells whether the master has the history of the masters with these ids. A promoted replica has the id of
// its old master as the second one. A master that is without replicas for an hour gives itself a new id and drops the
// second one: that is still the same process. The number of keys says nothing: clients can have written since.
func (m *Master) Continues(known []string) bool {
	return shareHistory(m.IDs, known) || len(m.IDs) == 1 && slices.Contains(known, m.Run)
}

// LookAtParkedSet (FORK) returns nil for a set without the start guard.
func (h *healer) LookAtParkedSet(ctx context.Context, rr *rrvb2.RedisReplication) (*ParkedSet, error) {
	if !k8sutils.HasStartGuard(rr) {
		return nil, nil
	}
	pods, err := PodsOfStatefulSet(ctx, h.k8s, rr.Namespace, rr.GetStatefulSetName())
	if err != nil {
		return nil, err
	}
	states, err := h.masters.readSet(ctx, h.k8s, h.redis, rr, pods)
	if err != nil {
		return nil, err
	}
	out := func(pod *corev1.Pod) bool { return h.cannotHoldData(ctx, pod) }
	return judgeParked(states, int(rr.Spec.GetReplicationCounts("replication")), out), nil
}

func judgeParked(states []PodState, size int, out func(*corev1.Pod) bool) *ParkedSet {
	set := ParkedSet{Unpicked: named(states, (*PodState).leftUnpicked)}
	empty := named(states, (*PodState).emptyReplica)
	unread := func(state *PodState) bool { return !state.Read && !state.emptyReplica() }
	set.Out = named(states, func(state *PodState) bool { return unread(state) && !state.Busy && out(&state.Pod) })
	set.Silent = named(states, func(state *PodState) bool { return unread(state) && !slices.Contains(set.Out, state.Pod.Name) })
	for i := range states {
		if state := &states[i]; state.leads() {
			set.Masters = append(set.Masters, Master{Pod: state.Pod.Name, IDs: state.IDs, Run: state.RunID})
			set.MasterHasData = set.MasterHasData || state.Keys > 0
		}
	}
	set.NoMaster = len(set.Masters) == 0
	set.Promotable = set.NoMaster && len(empty) > 0 && len(empty)+len(set.Out) >= size
	return &set
}

// named returns the names of the pods for which is holds.
func named(states []PodState, is func(*PodState) bool) (names []string) {
	for i := range states {
		if is(&states[i]) {
			names = append(names, states[i].Pod.Name)
		}
	}
	return names
}

func (s *PodState) leads() bool { return s.Read && s.Master }

// emptyReplica does not need Read: that is false for an empty pod too when it does not have the history of the set. A
// pod that answered has an id.
func (s *PodState) emptyReplica() bool {
	return (s.Read || len(s.IDs) > 0) && !s.Busy && !s.Master && s.Keys == 0
}

// leftUnpicked is true for a replica with a full copy that still has the priority of a parked or a preferred pod.
func (s *PodState) leftUnpicked() bool { return s.Read && s.Linked && s.Unpicked }

// cannotHoldData is true when Redis does not run in the pod, so that what was in its memory is gone. The state of a
// pod is only as good as the word of its node, and a pod with a volume at the data directory can have a file there.
func (h *healer) cannotHoldData(ctx context.Context, pod *corev1.Pod) bool {
	if keepsData(pod) || redisRuns(pod) {
		return false
	}
	if pod.Spec.NodeName == "" {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	node, err := h.k8s.CoreV1().Nodes().Get(ctx, pod.Spec.NodeName, metav1.GetOptions{})
	if err != nil {
		return false // not known, also when the operator may not read nodes
	}
	return slices.ContainsFunc(node.Status.Conditions, func(condition corev1.NodeCondition) bool {
		return condition.Type == corev1.NodeReady && condition.Status == corev1.ConditionTrue
	})
}

func keepsData(pod *corev1.Pod) bool {
	for _, volume := range pod.Spec.Volumes {
		if volume.PersistentVolumeClaim != nil {
			return true
		}
	}
	return slices.ContainsFunc(pod.Spec.Containers, func(container corev1.Container) bool {
		return slices.ContainsFunc(container.VolumeMounts, func(mount corev1.VolumeMount) bool {
			at := path.Clean(mount.MountPath)
			return at == dataDir || strings.HasPrefix(at, dataDir+"/")
		})
	})
}

// redisRuns is true when any container runs or when a started pod does not say.
func redisRuns(pod *corev1.Pod) bool {
	if len(pod.Status.ContainerStatuses) == 0 {
		return pod.Status.Phase != corev1.PodPending
	}
	name := pod.Spec.Containers[0].Name // Redis is always the first one, sidecars come after it
	return slices.ContainsFunc(pod.Status.ContainerStatuses, func(status corev1.ContainerStatus) bool {
		return status.Name == name && status.State.Running != nil
	})
}

// LeadParkedSet (FORK) makes one pod of a set that is proven empty the master, and tells the Sentinels in the order
// that they accept.
func (h *healer) LeadParkedSet(ctx context.Context, rr *rrvb2.RedisReplication, out []string) error {
	ctx, cancel := context.WithTimeout(ctx, leadLimit)
	defer cancel()
	helper, err := h.guardHelper(ctx, rr)
	if err != nil {
		return err
	}
	return helper.LeadEmptySet(ctx, out)
}

// RestorePriority (FORK) lets Sentinel pick a pod again that has its copy.
func (h *healer) RestorePriority(ctx context.Context, rr *rrvb2.RedisReplication, pod string) error {
	ctx, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	helper, err := h.guardHelper(ctx, rr)
	if err != nil {
		return err
	}
	return helper.RestorePriority(ctx, pod)
}

// guardHelper reaches the set the way its own pods do.
func (h *healer) guardHelper(ctx context.Context, rr *rrvb2.RedisReplication) (*startguard.Helper, error) {
	guard := rr.Spec.StartGuard
	password, err := GetPassword(ctx, h.k8s, rr.Namespace, rr.Spec.KubernetesConfig.ExistingPasswordSecret)
	if err != nil {
		return nil, err
	}
	sentinelPassword, err := GetPassword(ctx, h.k8s, rr.Namespace, guard.SentinelPasswordSecret)
	if err != nil {
		return nil, err
	}
	secure, err := k8sutils.LoadRedisTLSConfig(ctx, h.k8s, rr.Namespace, rr.Spec.TLS)
	if err != nil {
		return nil, err
	}
	_, domain, _ := strings.Cut(podHostname(rr.Namespace, rr.GetStatefulSetName()+"-0"), ".")
	set := &startguard.Set{
		Base: rr.GetStatefulSetName(), Number: -1, Size: int(rr.Spec.GetReplicationCounts("replication")), Domain: domain,
		Redis:    redis.ConnectionInfo{Port: "6379", Password: password, TLSConfig: secure},
		Sentinel: redis.ConnectionInfo{Port: "26379", Password: sentinelPassword},
		Service:  guard.SentinelService, Group: guard.MasterGroupName,
		Client: h.redis, Resolve: net.DefaultResolver.LookupHost,
	}
	if guard.SentinelTLS {
		set.Sentinel.TLSConfig = secure
	}
	if !strings.Contains(set.Service, ".") { // the operator runs in another namespace
		set.Service += "." + rr.Namespace + ".svc." + envs.GetServiceDNSDomain()
	}
	return startguard.NewHelper(set, startguard.Millis(guard.DownAfterMilliseconds, 5*time.Second), startguard.Millis(guard.FailoverTimeout, 30*time.Second)), nil
}
