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

// EmptyMaster (FORK) says why a pod that holds no keys must not be the master.
type EmptyMaster struct {
	Master string
	// Holders have data and do not follow the pod, Unread cannot be read and may have data.
	Holders, Unread []string
}

func (e *EmptyMaster) Error() string {
	return fmt.Sprintf("master %s holds no keys, but pods %v hold data and pods %v cannot be read; "+
		"when that data is given up, write one key to %s and it is taken", e.Master, e.Holders, e.Unread, e.Master)
}

// JudgeMaster returns nil when the pod may be the master. A replica that is online on it has its data, also
// when the keys differ for a moment, for example after FLUSHALL. One that is attached but still waits for its
// copy has its own.
//
// When no pod that can be read has data, only a pod that is not the published master is refused: a set that is
// really empty must not lose its master because the node of a replica is gone.
func JudgeMaster(name string, states []PodState) *EmptyMaster {
	at := slices.IndexFunc(states, func(state PodState) bool { return state.Pod.Name == name })
	if at < 0 || !states[at].Read || states[at].Keys > 0 {
		return nil
	}
	master, refused := states[at], &EmptyMaster{Master: name}
	for _, state := range states {
		follows := slices.ContainsFunc(master.Online, func(host string) bool {
			return podWithHost([]corev1.Pod{state.Pod}, addressHost(host)) != nil
		})
		switch {
		case state.Pod.Name == name || follows:
		case !state.Read:
			refused.Unread = append(refused.Unread, state.Pod.Name)
		case state.Keys > 0:
			refused.Holders = append(refused.Holders, state.Pod.Name)
		}
	}
	published := master.Pod.Labels[common.RedisRoleLabelKey] == common.RedisRoleLabelMaster
	if len(refused.Holders) == 0 && (published || len(refused.Unread) == 0) {
		return nil
	}
	return refused
}

// unlessRefused returns the pod, or none when it is empty and another one can hold the data. The Sentinels
// then stay as they are: the RedisReplication controller promotes a pod that has the data.
func (c *checker) unlessRefused(ctx context.Context, rr *rrvb2.RedisReplication, pods []corev1.Pod, pod corev1.Pod) (corev1.Pod, error) {
	states, err := ReadSet(ctx, c.k8s, c.redis, rr, pods)
	if err != nil {
		return corev1.Pod{}, err
	}
	if refused := JudgeMaster(pod.Name, states); refused != nil {
		log.FromContext(ctx).Error(refused, "Not pointing the Sentinels at an empty master")
		return corev1.Pod{}, nil
	}
	return pod, nil
}
