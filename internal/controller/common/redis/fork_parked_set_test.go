package redis

import (
	"testing"

	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

func seen(name string, state redisservice.DataState) PodState {
	return PodState{Pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}}, Read: !state.Busy, DataState: state}
}

func away(name string) PodState {
	return PodState{Pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}}}
}

func TestJudgeParked(t *testing.T) {
	parked, never := redisservice.DataState{Unpicked: true}, func(*corev1.Pod) bool { return false }
	two := []PodState{seen("r-0", parked), seen("r-1", parked)}
	for _, tt := range []struct {
		name   string
		states []PodState
		out    func(*corev1.Pod) bool
		want   ParkedSet
	}{
		{"all empty", append([]PodState{seen("r-2", parked)}, two...), never, ParkedSet{NoMaster: true, Promotable: true}},
		{"one does not exist yet", two, never, ParkedSet{NoMaster: true}},
		{"one is silent", append([]PodState{away("r-2")}, two...), never, ParkedSet{NoMaster: true, Silent: []string{"r-2"}}},
		{"one does not run", append([]PodState{away("r-2")}, two...), func(*corev1.Pod) bool { return true }, ParkedSet{NoMaster: true, Promotable: true, Out: []string{"r-2"}}},
		{"one loads", append([]PodState{seen("r-2", redisservice.DataState{Busy: true})}, two...), func(*corev1.Pod) bool { return true }, ParkedSet{NoMaster: true, Silent: []string{"r-2"}}},
		{"one has data", append([]PodState{seen("r-2", redisservice.DataState{Keys: 5})}, two...), never, ParkedSet{NoMaster: true}},
		{
			"an empty pod was promoted while one is silent",
			[]PodState{seen("r-0", redisservice.DataState{Master: true, IDs: []string{"a", "b"}, SecondOffset: 1}), away("r-1")},
			never,
			ParkedSet{Taken: "r-0", Silent: []string{"r-1"}},
		},
		{
			"a normal promotion of an empty set",
			[]PodState{seen("r-0", redisservice.DataState{Master: true, IDs: []string{"a", "b"}, SecondOffset: 90}), away("r-1")},
			never,
			ParkedSet{Silent: []string{"r-1"}},
		},
		{"the priority was left behind", []PodState{seen("r-0", redisservice.DataState{Keys: 5, Linked: true, Unpicked: true})}, never, ParkedSet{NoMaster: true, Unpicked: []string{"r-0"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, *judgeParked(tt.states, 3, tt.out))
		})
	}
}

func TestCannotHoldData(t *testing.T) {
	node := func(name string, ready corev1.ConditionStatus) *corev1.Node {
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}}},
		}
	}
	h := &healer{k8s: k8sfake.NewSimpleClientset(node("good", corev1.ConditionTrue), node("lost", corev1.ConditionUnknown))}
	stopped := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
	pod := func(node string, state corev1.ContainerState, mounts ...corev1.VolumeMount) *corev1.Pod {
		return &corev1.Pod{
			Spec:   corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{Name: "r", VolumeMounts: mounts}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "r", State: state}}},
		}
	}
	require.True(t, h.cannotHoldData(t.Context(), pod("good", stopped)))
	require.False(t, h.cannotHoldData(t.Context(), pod("lost", stopped)), "nobody can say what runs there")
	require.False(t, h.cannotHoldData(t.Context(), pod("unknown", stopped)))
	require.False(t, h.cannotHoldData(t.Context(), pod("good", corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})))
	require.False(t, h.cannotHoldData(t.Context(), pod("good", stopped, corev1.VolumeMount{MountPath: "/data"})))
	waiting := pod("", corev1.ContainerState{})
	waiting.Status = corev1.PodStatus{Phase: corev1.PodPending}
	require.True(t, h.cannotHoldData(t.Context(), waiting), "it has no node")
}
