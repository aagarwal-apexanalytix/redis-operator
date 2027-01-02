package redis

import (
	"context"
	"fmt"
	"slices"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	common "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// EmptyMasterError (FORK) says why a pod that holds no keys must not be the master.
type EmptyMasterError struct {
	Master string
	// Holders have data and do not follow the pod, Unread cannot be read and may have data.
	Holders, Unread []string
	// Promote is the pod to use instead, "" when that is not safe. Others are the remaining pods that answer.
	Promote string
	Others  []string
	// Key changes when one of the two pods is replaced.
	Key string
}

func (e *EmptyMasterError) Error() string {
	return fmt.Sprintf("master %s holds no keys, but pods %v hold data and pods %v cannot be read; "+
		"when that data is given up, write one key to %s and it is taken", e.Master, e.Holders, e.Unread, e.Master)
}

// JudgeMaster returns nil when the pod may be the master. A replica that is online on it has its data, also
// when the keys differ for a moment, for example after FLUSHALL. One that is attached but still waits for its
// copy has its own.
//
// When no pod that can be read has data, only a pod that is not the published master is refused: a set that is
// really empty must not lose its master because the node of a replica is gone. Nor one that was promoted because
// the node of the master is gone: it has a second replication id, a pod that is back without data has one. With
// storage that proves nothing, a master that loads its file has two as well: there the last look must have found the
// set empty, see OfEmptySet.
func JudgeMaster(name string, states []PodState, storage bool) *EmptyMasterError {
	at := slices.IndexFunc(states, func(state PodState) bool { return state.Pod.Name == name })
	if at < 0 || !states[at].Read || states[at].Keys > 0 {
		return nil
	}
	master, refused := states[at], &EmptyMasterError{Master: name}
	refused.Holders, refused.Unread = dataElsewhere(&master, states)
	published := master.Pod.Labels[common.RedisRoleLabelKey] == common.RedisRoleLabelMaster
	promoted := len(master.IDs) > 1 && !storage
	if len(refused.Holders) == 0 && (published || promoted || master.OfEmptySet || len(refused.Unread) == 0) {
		return nil
	}
	return refused
}

// dataElsewhere returns the pods that have data of their own, and those that may have.
func dataElsewhere(master *PodState, states []PodState) (holders, unread []string) {
	for _, state := range states {
		if state.Pod.Name == master.Pod.Name || lists(master.Online, &state.Pod) {
			continue
		}
		if state.Read && state.Keys > 0 {
			holders = append(holders, state.Pod.Name)
		}
		if !state.Read && !neverStarted(&state.Pod) {
			unread = append(unread, state.Pod.Name)
		}
	}
	return holders, unread
}

func lists(hosts []string, pod *corev1.Pod) bool {
	return slices.ContainsFunc(hosts, func(host string) bool {
		return podWithHost([]corev1.Pod{*pod}, addressHost(host)) != nil
	})
}

// neverStarted reports whether the pod cannot hold data: nothing ran in it yet and it has no volume from before.
func neverStarted(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodPending && !slices.ContainsFunc(pod.Spec.Volumes, func(volume corev1.Volume) bool {
		return volume.PersistentVolumeClaim != nil
	})
}

// RefuseEmptyMaster (FORK) returns the empty pod that is about to be the master of the set although another one
// can hold the data, nil when there is none. That pod loses the label that sends clients to it. named is the
// address that the Sentinels name.
func (h *healer) RefuseEmptyMaster(ctx context.Context, rr *rrvb2.RedisReplication, named string) (*EmptyMasterError, error) {
	size := int(rr.Spec.GetReplicationCounts("replication"))
	if size < 2 {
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
	master, byName := emptyCandidate(states, named, rr.Status.MasterNode)
	if master == nil {
		return nil, nil
	}
	refused := JudgeMaster(master.Pod.Name, states, rr.Spec.Storage != nil)
	if refused == nil {
		return nil, nil
	}
	refused.choose(master, states, size, byName)
	if master.Pod.Labels[common.RedisRoleLabelKey] == common.RedisRoleLabelMaster {
		return refused, h.removeRoleLabel(ctx, rr.Namespace, master.Pod.Name)
	}
	return refused, nil
}

// emptyCandidate returns the pod that would be taken when it holds no keys: the one that the Sentinels name, else
// the recorded one, else any master. The second result tells whether the Sentinels name it.
func emptyCandidate(states []PodState, named, recorded string) (*PodState, bool) {
	if state := stateOf(states, named); named != "" && state != nil {
		return state.ifEmptyMaster(), true
	}
	at := slices.IndexFunc(states, func(state PodState) bool {
		return state.Pod.Name == recorded && state.Read && state.Master
	})
	if at < 0 {
		at = slices.IndexFunc(states, func(state PodState) bool { return state.ifEmptyMaster() != nil })
	}
	if at < 0 {
		return nil, false
	}
	return states[at].ifEmptyMaster(), false
}

func (s *PodState) ifEmptyMaster() *PodState {
	if s.Read && s.Master && s.Keys == 0 {
		return s
	}
	return nil
}

// choose looks for the pod to promote. All pods must be read, except when the Sentinels name the empty pod: they
// link the pods that have data to it, so waiting would lose that. Nobody may follow the empty pod, and the pods
// with data must have the same history: offsets of different ones say nothing.
func (e *EmptyMasterError) choose(master *PodState, states []PodState, size int, byName bool) {
	var read []string
	for _, state := range states {
		if state.Read {
			read = append(read, state.Pod.Name)
		}
	}
	best := newestOf(e.Holders, states)
	followed := slices.ContainsFunc(states, func(state PodState) bool { return lists(master.Attached, &state.Pod) })
	if best == nil || followed || (len(read) < size && !byName) {
		return
	}
	e.Promote, e.Key = best.Pod.Name, string(master.Pod.UID)+"/"+string(best.Pod.UID)
	for _, name := range read {
		if name != e.Master && name != e.Promote {
			e.Others = append(e.Others, name)
		}
	}
}

// newestOf returns the pod that already is a master, else the one with the highest offset. It returns nil when the
// histories differ or two are masters.
func newestOf(names []string, states []PodState) (best *PodState) {
	for i := range states {
		state := &states[i]
		if !slices.Contains(names, state.Pod.Name) {
			continue
		}
		if best != nil && (!shareHistory(state.IDs, best.IDs) || (state.Master && best.Master)) {
			return nil
		}
		if best == nil || state.newerThan(best) {
			best = state
		}
	}
	return best
}

// newerThan prefers a master: its replica can show a higher offset, because it was read a moment later.
func (s *PodState) newerThan(other *PodState) bool {
	if s.Master != other.Master {
		return s.Master
	}
	return s.Offset > other.Offset
}

// HoldFailovers (FORK) keeps both controllers from asking for a failover while a pod is promoted directly. It
// returns false when one can be running.
func (h *healer) HoldFailovers(rr *rrvb2.RedisReplication) (free bool) {
	h.masters.change(setKey(rr), func(record *masterRecord) {
		free = record.asked.IsZero() || h.clock().Sub(record.asked) >= failoverPause
		if free {
			record.asked = h.clock()
		}
	})
	return free
}

// unlessRefused returns the pod, or none when it is empty and another one can hold the data, or when its keys cannot
// be read. The Sentinels then stay as they are: the RedisReplication controller promotes a pod that has the data.
func (c *checker) unlessRefused(ctx context.Context, rr *rrvb2.RedisReplication, pods []corev1.Pod, pod corev1.Pod) (corev1.Pod, error) {
	states, err := c.masters.readSet(ctx, c.k8s, c.redis, rr, pods)
	if err != nil {
		return corev1.Pod{}, err
	}
	if !slices.ContainsFunc(states, func(state PodState) bool { return state.Pod.Name == pod.Name && state.Read }) {
		log.FromContext(ctx).Info("Not pointing the Sentinels at a master whose keys cannot be read", "pod", pod.Name)
		return corev1.Pod{}, nil
	}
	if refused := JudgeMaster(pod.Name, states, rr.Spec.Storage != nil); refused != nil {
		log.FromContext(ctx).Info("Not pointing the Sentinels at an empty master", "reason", refused.Error())
		return corev1.Pod{}, nil
	}
	return pod, nil
}
