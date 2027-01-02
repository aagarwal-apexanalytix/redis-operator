package redis

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/agent/startguard"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common"
	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

// rolloutFixture is a healthy set of three with its own Sentinels. Pod 0 leads, every pod has the old template.
type rolloutFixture struct {
	rr             *rrvb2.RedisReplication
	set, sentinels *appsv1.StatefulSet
	pods, voters   []*corev1.Pod
	data           map[string]redisservice.DataState // by address
	dataErr        map[string]error
	silent, tilt   map[string]bool
	mu             sync.Mutex
	failovers      []string
	failoverErr    error
	reached        string // the process of pod 1 that the Sentinels know
}

type rolloutService struct {
	redisservice.Service
	f    *rolloutFixture
	host string
}

func (f *rolloutFixture) Connect(info *redisservice.ConnectionInfo) redisservice.Service {
	return &rolloutService{f: f, host: info.Host}
}

func (s *rolloutService) DataState(context.Context) (redisservice.DataState, error) {
	return s.f.data[s.host], s.f.dataErr[s.host]
}

func (s *rolloutService) GetInfoSentinel(context.Context) (*redisservice.InfoSentinelResult, error) {
	if s.f.silent[s.host] {
		return nil, errors.New("i/o timeout")
	}
	return &redisservice.InfoSentinelResult{Tilt: s.f.tilt[s.host]}, nil
}

func (s *rolloutService) SentinelMaster(context.Context, string) (map[string]string, error) {
	return map[string]string{"ip": "10.0.0.10", "port": "6379", "flags": "master", "runid": "run-0"}, nil
}

func (s *rolloutService) SentinelReplicaStates(context.Context, string) ([]redisservice.SentinelReplicaState, error) {
	return []redisservice.SentinelReplicaState{{Host: "10.0.0.11", RunID: cmp.Or(s.f.reached, "run-1")}, {Host: "10.0.0.12", RunID: "run-2"}}, nil
}

func (s *rolloutService) SentinelFailover(context.Context, string) error {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	s.f.failovers = append(s.f.failovers, s.host)
	return s.f.failoverErr
}

func rolloutTestPod(sts *appsv1.StatefulSet, at int, ip, revision string) *corev1.Pod {
	name := sts.Name + "-" + strconv.Itoa(at)
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: sts.Namespace, UID: types.UID("uid-" + name),
			Labels:          map[string]string{"app": sts.Name, appsv1.ControllerRevisionHashLabelKey: revision},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "StatefulSet", Name: sts.Name, UID: sts.UID, Controller: ptr.To(true)}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "redis", Env: []corev1.EnvVar{{Name: startguard.EnvSize, Value: "3"}}}}},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: ip, PodIPs: []corev1.PodIP{{IP: ip}},
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "redis", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
		},
	}
}

func rolloutTestSet(name, revision string) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID("uid-" + name)},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(int32(3)), Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			UpdateStrategy: appsv1.StatefulSetUpdateStrategy{Type: appsv1.OnDeleteStatefulSetStrategyType},
		},
		Status: appsv1.StatefulSetStatus{UpdateRevision: revision},
	}
}

func newRolloutFixture() *rolloutFixture {
	f := &rolloutFixture{
		rr:  &rrvb2.RedisReplication{ObjectMeta: metav1.ObjectMeta{Name: "cache", Namespace: "default"}},
		set: rolloutTestSet("cache", "new"), sentinels: rolloutTestSet("sentinel", "same"),
		data: map[string]redisservice.DataState{}, dataErr: map[string]error{}, silent: map[string]bool{}, tilt: map[string]bool{},
	}
	f.rr.Spec.Size = ptr.To(int32(3))
	for i := range 3 {
		ip := fmt.Sprintf("10.0.0.1%d", i)
		pod := rolloutTestPod(f.set, i, ip, "old")
		state := redisservice.DataState{Keys: 500, IDs: []string{"history"}, Offset: 1000, RunID: "run-" + strconv.Itoa(i)}
		if i == 0 {
			pod.Labels[common.RedisRoleLabelKey] = common.RedisRoleLabelMaster
			state.Master = true
		} else {
			pod.Labels[common.RedisRoleLabelKey] = "slave"
			state.Upstream, state.Linked = "10.0.0.10", true
		}
		f.pods, f.data[ip] = append(f.pods, pod), state
		f.voters = append(f.voters, rolloutTestPod(f.sentinels, i, fmt.Sprintf("10.0.1.1%d", i), "same"))
	}
	return f
}

func (f *rolloutFixture) start() (*healer, *k8sfake.Clientset, *SentinelVoters) {
	k8s := k8sfake.NewSimpleClientset(f.set, f.sentinels)
	voters := &SentinelVoters{ExpectedSize: 3, Group: "group", Namespace: "default", standalone: true}
	for i := range f.pods {
		_ = k8s.Tracker().Add(f.pods[i])
		_ = k8s.Tracker().Add(f.voters[i])
		voters.Pods = append(voters.Pods, *f.voters[i])
	}
	return &healer{redis: f, k8s: k8s}, k8s, voters
}

func TestNextRolloutStepReadsTheSet(t *testing.T) {
	tests := map[string]struct {
		change func(*rolloutFixture)
		want   RolloutStep
	}{
		"healthy":          {func(*rolloutFixture) {}, RolloutStep{Action: RolloutDelete, Pod: "cache-2", UID: "uid-cache-2", Reason: "every pod is whole"}},
		"every pod is new": {func(f *rolloutFixture) { f.set.Status.UpdateRevision = "old" }, RolloutStep{Action: RolloutDone}},
		"one Sentinel is down": {
			func(f *rolloutFixture) { f.silent["10.0.1.11"] = true },
			RolloutStep{Action: RolloutDelete, Pod: "cache-2", UID: "uid-cache-2", Reason: "every pod is whole", Alarm: "only 2 of 3 Sentinels answer"},
		},
		"the change was not seen yet": {func(f *rolloutFixture) { f.set.Generation = 2 }, *wait("the StatefulSet was changed just now")},
		"not OnDelete": {
			func(f *rolloutFixture) { f.set.Spec.UpdateStrategy.Type = appsv1.RollingUpdateStatefulSetStrategyType },
			*wait("the update strategy of the StatefulSet is not OnDelete"),
		},
		"a Sentinel is in tilt":     {func(f *rolloutFixture) { f.tilt["10.0.1.11"] = true }, *wait("the Sentinel sentinel-1 is in tilt")},
		"the Sentinels are renewed": {func(f *rolloutFixture) { f.sentinels.Status.UpdateRevision = "next" }, *wait("the Sentinels are being renewed")},
		"the label stays on the old master": {
			func(f *rolloutFixture) { f.pods[1].Labels[common.RedisRoleLabelKey] = common.RedisRoleLabelMaster },
			*wait("the service of the master does not lead to cache-0 only"),
		},
		"up, but the process is a new one": {
			func(f *rolloutFixture) { f.reached = "run-before" },
			*wait("cache-1 is not whole: a Sentinel does not see its present process up"),
		},
		"a copy of a copy": {
			func(f *rolloutFixture) {
				state := f.data["10.0.0.11"]
				state.Upstream = "10.0.0.12"
				f.data["10.0.0.11"] = state
			},
			*wait("cache-1 is not whole: it copies from another server than the master"),
		},
		"the password was changed": {
			func(f *rolloutFixture) {
				f.dataErr["10.0.0.11"] = errors.New("WRONGPASS invalid username-password pair")
			},
			*wait("cache-1 refuses the password and can hold data: the password was changed"),
		},
		"the CA was changed, for the Sentinels too": {
			func(f *rolloutFixture) {
				f.dataErr["10.0.0.11"] = errors.New("tls: failed to verify certificate: x509: certificate signed by unknown authority")
				f.silent["10.0.1.10"], f.silent["10.0.1.11"], f.silent["10.0.1.12"] = true, true, true
			},
			*wait("the certificate of cache-1 does not fit the CA in the Secret and it can hold data: the CA was changed"),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newRolloutFixture()
			tt.change(f)
			h, _, voters := f.start()
			step, err := h.NextRolloutStep(t.Context(), f.rr, voters)
			require.NoError(t, err)
			require.Equal(t, tt.want, step)
		})
	}
}

func TestBrokenCountsOnlyWithoutABreak(t *testing.T) {
	now := time.Now()
	h := &healer{now: func() time.Time { return now }}
	pod := &rolloutPod{}
	pod.Pod.UID = "a"
	require.Zero(t, h.brokenFor(pod))
	now = now.Add(time.Minute)
	require.Equal(t, time.Minute, h.brokenFor(pod))
	pod.Ready, pod.Busy = true, true
	require.Zero(t, h.brokenFor(pod), "it loads its keys")
	pod.Ready = false
	now = now.Add(time.Minute)
	require.Zero(t, h.brokenFor(pod), "it begins anew")
}

func TestRenewPodNamesTheUID(t *testing.T) {
	f := newRolloutFixture()
	h, k8s, _ := f.start()
	require.NoError(t, h.RenewPod(t.Context(), f.rr, RolloutStep{Pod: "cache-2", UID: "uid-cache-2"}))
	actions := k8s.Actions()
	deleted, ok := actions[len(actions)-1].(k8stesting.DeleteActionImpl)
	require.True(t, ok)
	require.Equal(t, "cache-2", deleted.Name)
	require.Equal(t, types.UID("uid-cache-2"), *deleted.DeleteOptions.Preconditions.UID)
}

func TestMoveMasterAsksOneSentinelOnly(t *testing.T) {
	for name, refused := range map[string]error{"accepted": nil, "refused": errors.New("NOGOODSLAVE")} {
		t.Run(name, func(t *testing.T) {
			f := newRolloutFixture()
			f.failoverErr = refused
			h, _, voters := f.start()
			require.ErrorIs(t, h.MoveMaster(t.Context(), voters), refused)
			require.Len(t, f.failovers, 1)
		})
	}
}

func TestRefusesLogin(t *testing.T) {
	require.True(t, refusesLogin(errors.New("NOAUTH Authentication required.")))
	require.True(t, refusesLogin(errors.New("-WRONGPASS invalid username-password pair")))
	require.False(t, refusesLogin(errors.New("LOADING Redis is loading the dataset in memory")))
	require.False(t, refusesLogin(errors.New("dial tcp: i/o timeout")))
	require.False(t, refusesLogin(nil))
}
