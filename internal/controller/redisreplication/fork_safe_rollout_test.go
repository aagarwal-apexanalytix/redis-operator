package redisreplication

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	redishealer "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/k8sutils"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// rolloutPause is twice the failover timeout of the set of startRollout.
const rolloutPause = 20 * time.Second

type rolloutTest struct {
	r        *Reconciler
	healer   *fakeHealer
	instance *rrvb2.RedisReplication
	events   chan string
	now      *time.Time
}

func startRollout(t *testing.T) *rolloutTest {
	t.Helper()
	setGenerateConfigInInitContainer(t, true)
	r, instance, _, now := startEmpty(t, nil)
	require.NoError(t, r.Create(t.Context(), newStandaloneSentinelForTest("sentinel", instance.Name)))
	instance.Spec.StartGuard = &rrvb2.StartGuard{SentinelService: "sentinels", FailoverTimeout: "10000", SafeRollout: true}
	return &rolloutTest{r: r, healer: r.Healer.(*fakeHealer), instance: instance, events: r.Recorder.(*record.FakeRecorder).Events, now: now}
}

func (s *rolloutTest) pass(t *testing.T, after time.Duration) time.Duration {
	t.Helper()
	*s.now = s.now.Add(after)
	result, err := s.r.rollOut(t.Context(), s.instance)
	require.NoError(t, err)
	return result.RequeueAfter
}

func TestRolloutDoesNothingWithoutTheOption(t *testing.T) {
	s := startRollout(t)
	s.instance.Spec.StartGuard.SafeRollout = false
	s.healer.step = redishealer.RolloutStep{Action: redishealer.RolloutDelete, Pod: otherPod}
	require.Zero(t, s.pass(t, 0))
	require.Empty(t, s.healer.renewed)
	require.Empty(t, s.events)
}

func TestRolloutIsRefusedWithItsReason(t *testing.T) {
	tests := map[string]struct {
		change func(*rrvb2.RedisReplication)
		reason string
	}{
		"own strategy": {func(set *rrvb2.RedisReplication) {
			set.Spec.KubernetesConfig.UpdateStrategy.Type = appsv1.RollingUpdateStatefulSetStrategyType
		}, "updateStrategy of its own"},
		"Sentinels in the set": {func(set *rrvb2.RedisReplication) { set.Spec.Sentinel = &rrvb2.Sentinel{Size: 3} }, "spec.sentinel"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := startRollout(t)
			tt.change(s.instance)
			s.healer.step = redishealer.RolloutStep{Action: redishealer.RolloutDelete, Pod: otherPod}
			require.Zero(t, s.pass(t, 0))
			require.Empty(t, s.healer.renewed)
			require.Len(t, s.events, 1)
			event := <-s.events
			require.Contains(t, event, "SafeRolloutIgnored")
			require.Contains(t, event, tt.reason)
		})
	}
}

func TestRolloutRenewsOnePodForEachPass(t *testing.T) {
	s := startRollout(t)
	s.healer.step = redishealer.RolloutStep{Action: redishealer.RolloutDelete, Pod: otherPod, Reason: "every pod is whole"}
	require.Equal(t, rolloutRetry, s.pass(t, 0))
	require.Equal(t, []string{otherPod}, s.healer.renewed)
	require.Contains(t, <-s.events, "PodRenewed")

	for name, err := range map[string]error{
		"another uid": apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, otherPod, errors.New("uid")),
		"gone":        apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, otherPod),
	} {
		t.Run(name, func(t *testing.T) {
			s.healer.renewErr = err
			require.Equal(t, rolloutRetry, s.pass(t, rolloutRetry))
			require.Empty(t, s.events, "it is looked at anew, and is no alarm")
		})
	}
}

func TestRolloutWaitsAndThenGivesAnAlarm(t *testing.T) {
	s := startRollout(t)
	s.healer.step = redishealer.RolloutStep{Reason: "clusterSize changes together with the template"}
	require.Equal(t, rolloutRetry, s.pass(t, 0))
	s.pass(t, rolloutAlarm-time.Second)
	require.Empty(t, s.events)
	s.pass(t, time.Second)
	require.Len(t, s.events, 1)
	event := <-s.events
	require.Contains(t, event, "RolloutWaiting")
	require.Contains(t, event, "clusterSize")
	s.pass(t, time.Second)
	require.Empty(t, s.events, "not in every pass")
	require.Empty(t, s.healer.renewed)

	s.healer.step = redishealer.RolloutStep{Action: redishealer.RolloutDone}
	require.Zero(t, s.pass(t, time.Second))
	_, found := s.r.rollouts.Load(client.ObjectKeyFromObject(s.instance))
	require.False(t, found)
}

func TestRolloutMovesTheMasterAfterTwoLevelLooks(t *testing.T) {
	s := startRollout(t)
	move, wait := redishealer.RolloutStep{Action: redishealer.RolloutFailover, Pod: holderPod}, redishealer.RolloutStep{Reason: "not level"}
	s.healer.step = move
	require.Equal(t, rolloutLook, s.pass(t, 0))
	s.healer.step = wait
	s.pass(t, rolloutLook)
	s.healer.step = move
	require.Equal(t, rolloutLook, s.pass(t, rolloutRetry), "a look that was not level begins anew")
	require.Zero(t, s.healer.moves)
	require.Equal(t, rolloutRetry, s.pass(t, rolloutLook))
	require.Equal(t, 1, s.healer.moves)
}

func TestRolloutAsksAgainOnlyAfterThePause(t *testing.T) {
	for name, refused := range map[string]error{"refused": errors.New("NOGOODSLAVE"), "came to nothing": nil} {
		t.Run(name, func(t *testing.T) {
			s := startRollout(t)
			s.healer.step, s.healer.moveErr = redishealer.RolloutStep{Action: redishealer.RolloutFailover, Pod: holderPod}, refused
			s.pass(t, 0)
			s.pass(t, rolloutLook)
			require.Equal(t, 1, s.healer.moves)
			s.pass(t, rolloutPause-time.Second)
			s.pass(t, 0)
			require.Equal(t, 1, s.healer.moves, "no second one before the pause")
			s.pass(t, time.Second)
			s.pass(t, rolloutLook)
			require.Equal(t, 2, s.healer.moves)
			require.Empty(t, s.events)
			s.pass(t, rolloutPause)
			require.Len(t, s.events, 1, "the alarm comes after the second one")
			require.Contains(t, <-s.events, "2 failovers did not move the master")
			s.pass(t, time.Hour)
			s.pass(t, rolloutLook)
			require.Equal(t, 2, s.healer.moves, "a person has to look")
		})
	}
}

// These passes end before rollOut. The time must count all the same, and no pod may be renewed.
func TestRolloutAlarmWhenAPassEndsEarly(t *testing.T) {
	hanging := names(voteOld, "1")
	hanging["flags"] = "master,failover_in_progress"
	healthy := []map[string]string{names(voteOld, "1"), names(voteOld, "1"), names(voteOld, "1")}
	tests := map[string]struct {
		vote   voteCase
		failed error // of the questions to the pods
		reason string
	}{
		"one of three Sentinels answers": {voteCase{sentinels: healthy, unreachable: 2}, nil, "not settled"},
		"a failover hangs":               {voteCase{sentinels: []map[string]string{hanging, hanging, hanging}}, nil, "not settled"},
		"the password was changed":       {voteCase{sentinels: healthy}, errors.New("WRONGPASS invalid username-password pair"), "WRONGPASS"},
		"the CA was changed":             {voteCase{sentinels: healthy}, errors.New("x509: certificate signed by unknown authority"), "unknown authority"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := startRollout(t)
			answers := sentinelAnswers{masters: map[string]map[string]string{}, refusing: map[string]bool{}}
			_, objects := tt.vote.addSentinels(s.instance, answers)
			s.r.K8sClient = fake.NewSimpleClientset(append(objects, s.pods(1)...)...)
			s.r.Client = ctrlClientWith(t, s.instance, newStandaloneSentinelForTest("example", s.instance.Name))
			s.r.sentinelClient = answers
			s.r.RedisReplicationTopology = func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication) (k8sutils.RedisReplicationTopology, error) {
				return k8sutils.RedisReplicationTopology{}, tt.failed
			}
			s.healer.step = redishealer.RolloutStep{Action: redishealer.RolloutDelete, Pod: otherPod}
			pass := func(after time.Duration) {
				*s.now = s.now.Add(after)
				_, err := s.r.runSteps(t.Context(), s.instance, 0, s.r.steps()[2:])
				require.Equal(t, tt.failed != nil, err != nil)
			}
			pass(0)
			pass(rolloutAlarm - time.Second)
			require.Empty(t, s.events)
			pass(time.Second)
			require.Len(t, s.events, 1)
			event := <-s.events
			require.Contains(t, event, "RolloutWaiting")
			require.Contains(t, event, tt.reason)
			require.Empty(t, s.healer.renewed)
			require.Zero(t, s.healer.moves)
		})
	}
}

// pods returns the StatefulSet and its pods. The one with the number old has an older template.
func (s *rolloutTest) pods(old int) []runtime.Object {
	sts := replicationSTS(s.instance)
	sts.Status.UpdateRevision = "new"
	objects := []runtime.Object{sts}
	for i := range 3 {
		labels := map[string]string{"app": s.instance.Name, appsv1.ControllerRevisionHashLabelKey: "new"}
		if i == old {
			labels[appsv1.ControllerRevisionHashLabelKey] = "old"
		}
		objects = append(objects, newRunningPodForTest("default", fmt.Sprintf("%s-%d", s.instance.Name, i), fmt.Sprintf("10.0.0.1%d", i), labels, true))
	}
	return objects
}

func TestPodsStayHeldUntilEachOneIsRenewed(t *testing.T) {
	s := startRollout(t)
	live := func() bool {
		var set rrvb2.RedisReplication
		require.NoError(t, s.r.Get(t.Context(), client.ObjectKeyFromObject(s.instance), &set))
		return set.Status.RolloutHeld
	}
	require.NoError(t, s.r.holdRollout(t.Context(), s.instance))
	require.True(t, live())
	require.NoError(t, s.r.releaseRollout(t.Context(), s.instance))
	require.True(t, live(), "the option is on")

	s.instance.Spec.StartGuard.SafeRollout = false
	cluster := func(old int) { s.r.K8sClient = fake.NewSimpleClientset(s.pods(old)...) }
	unseen := s.pods(1)
	unseen[0].(*appsv1.StatefulSet).Generation = 2
	s.r.K8sClient = fake.NewSimpleClientset(unseen...)
	require.NoError(t, s.r.releaseRollout(t.Context(), s.instance))
	require.True(t, live())
	require.Empty(t, s.events, "the StatefulSet was written just now, nobody knows yet")
	cluster(1)
	require.NoError(t, s.r.releaseRollout(t.Context(), s.instance))
	require.True(t, live(), "a rolling update would begin")
	require.Contains(t, <-s.events, "RolloutHeld")
	cluster(-1)
	require.NoError(t, s.r.releaseRollout(t.Context(), s.instance))
	require.False(t, live())
}
