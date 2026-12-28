package redisreplication

// FORK: the operator follows the sentinels, and keeps every replica on the address of the master.

import (
	"context"
	"errors"
	"fmt"
	"testing"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// sentinelAnswers maps a sentinel IP to its SENTINEL MASTER fields. A missing one cannot be reached.
type sentinelAnswers struct {
	masters  map[string]map[string]string
	replicas []string
	refusing map[string]bool // those that do not give their replicas
}

func (a sentinelAnswers) Connect(info *redis.ConnectionInfo) redis.Service {
	return &sentinelAnswer{all: a, host: info.Host}
}

type sentinelAnswer struct {
	fakeSentinelInfoService
	all  sentinelAnswers
	host string
}

func (s *sentinelAnswer) SentinelMaster(context.Context, string) (map[string]string, error) {
	fields, ok := s.all.masters[s.host]
	if !ok {
		return nil, errors.New("connection refused")
	}
	return fields, nil
}

func (s *sentinelAnswer) SentinelReplicas(context.Context, string) ([]string, error) {
	if s.all.refusing[s.host] {
		return nil, errors.New("NOPERM")
	}
	return s.all.replicas, nil
}

const (
	voteOld     = "example-replication-0"
	voteReplica = "example-replication-1"
	voteNew     = "example-replication-2"
	voteGone    = "gone"
)

var voteIPs = map[string]string{voteOld: "10.0.0.10", voteReplica: "10.0.0.11", voteNew: "10.0.0.12", voteGone: "10.0.0.99"}

func names(pod, epoch string) map[string]string {
	return map[string]string{"ip": voteIPs[pod], "port": "6379", "config-epoch": epoch, "flags": "master"}
}

type voteCase struct {
	masters, slaves []string
	sentinels       []map[string]string // nil: no RedisSentinel resource; fewer than 3: the others have no pod
	unreachable     int                 // sentinels at the end of the list that run but do not answer
	refusing        int                 // sentinels at the start of the list that refuse SENTINEL REPLICAS
	tracked         []string            // pods Sentinel knows as replicas
	drifted         []string
	noCopies        bool     // no master has a pod of the set attached
	empty           []string // pods without keys
}

type voteResult struct {
	linkedTo string // "" when no pod was re-pointed
	targets  []string
	status   string // recorded master
	master   string // labelled master
}

// addSentinels returns the custom resources and the Sentinel objects of the case and fills in the answers.
func (tt voteCase) addSentinels(instance *rrvb2.RedisReplication, answers sentinelAnswers) ([]client.Object, []runtime.Object) {
	crs := []client.Object{instance}
	var objs []runtime.Object
	if tt.sentinels != nil {
		rs := newStandaloneSentinelForTest("example", instance.Name)
		crs = append(crs, rs)
		sentinelLabels := map[string]string{"app": rs.GetStatefulSetName()}
		objs = append(objs, &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: rs.GetStatefulSetName(), Namespace: "default"},
			Spec:       appsv1.StatefulSetSpec{Selector: &metav1.LabelSelector{MatchLabels: sentinelLabels}},
		})
		for i, fields := range tt.sentinels {
			ip := fmt.Sprintf("10.0.1.1%d", i)
			objs = append(objs, newRunningPodForTest("default", fmt.Sprintf("%s-%d", rs.GetStatefulSetName(), i), ip, sentinelLabels, false))
			answers.refusing[ip] = i < tt.refusing
			if i < len(tt.sentinels)-tt.unreachable {
				answers.masters[ip] = fields
			}
		}
	}
	return crs, objs
}

// reconcileVote runs a whole replication round with standalone sentinels (RedisSentinel resources). The
// real-master hook answers what connected_slaves alone suggests: the old master, which kept its reader.
func reconcileVote(t *testing.T, tt voteCase) voteResult {
	t.Helper()
	instance := newReplicationInstanceForTest()
	instance.Status.MasterNode = voteOld
	labels := map[string]string{"app": instance.Name}
	objs := []runtime.Object{replicationSTS(instance)}
	for _, pod := range []string{voteOld, voteReplica, voteNew} {
		objs = append(objs, newRunningPodForTest("default", pod, voteIPs[pod], labels, true))
	}
	answers := sentinelAnswers{masters: map[string]map[string]string{}, refusing: map[string]bool{}}
	for _, pod := range tt.tracked {
		answers.replicas = append(answers.replicas, voteIPs[pod]+":6379")
	}
	crs, sentinelObjs := tt.addSentinels(instance, answers)
	objs = append(objs, sentinelObjs...)
	crClient := clientfake.NewClientBuilder().WithScheme(ctrlClientWith(t).Scheme()).WithObjects(crs...).WithStatusSubresource(instance).Build()
	keys := map[string]int64{voteOld: 1, voteReplica: 1, voteNew: 1}
	for _, pod := range tt.empty {
		keys[pod] = 0
	}
	healer := &fakeHealer{}
	var got voteResult
	r := &Reconciler{
		Client:                   crClient,
		K8sClient:                fake.NewSimpleClientset(objs...),
		Healer:                   healer,
		Checker:                  keyCountsOf(keys),
		sentinelClient:           answers,
		RedisReplicationTopology: topologyOf(tt.masters, tt.slaves, nil),
		AttachedReplicasKnown:    knownAttached(true),
		RedisReplicationRealMaster: func(_ context.Context, _ kubernetes.Interface, _ *rrvb2.RedisReplication, masters []string) string {
			if len(tt.slaves) > 0 && !tt.noCopies && masters[0] == voteOld {
				return voteOld
			}
			return ""
		},
		RedisReplicationAttachedSlaves: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, string) int {
			return len(tt.slaves)
		},
		DriftedReplicas: func(_ context.Context, _ kubernetes.Interface, _ *rrvb2.RedisReplication, _ string, _ []string, byHostname bool) ([]string, error) {
			assert.Equal(t, tt.sentinels == nil, byHostname, "these sentinels do not resolve hostnames")
			return tt.drifted, nil
		},
		CreateRedisReplicationLink: func(_ context.Context, _ kubernetes.Interface, _ *rrvb2.RedisReplication, targets []string, master string) error {
			got.linkedTo, got.targets = master, targets
			return nil
		},
	}
	require.NoError(t, crClient.Get(context.Background(), client.ObjectKeyFromObject(instance), instance))
	_, err := r.reconcileReplication(context.Background(), instance)
	require.NoError(t, err)
	stored := &rrvb2.RedisReplication{}
	require.NoError(t, crClient.Get(context.Background(), client.ObjectKeyFromObject(instance), stored))
	got.status, got.master = stored.Status.MasterNode, healer.master
	return got
}

var allVotePods = []string{voteOld, voteReplica, voteNew}

var standaloneSentinelCases = []struct {
	name string
	voteCase
	wantLinkTo string
	wantStatus string
}{
	{
		name: "two masters, a reader on the old one: the master the sentinels name stays master",
		voteCase: voteCase{
			masters: []string{voteOld, voteNew}, slaves: []string{voteReplica},
			sentinels: []map[string]string{names(voteNew, "7"), names(voteNew, "7"), names(voteNew, "7")},
		},
		wantLinkTo: voteNew, wantStatus: voteNew,
	},
	{
		// Sentinel demotes a returning master it tracks by itself; the operator only follows.
		name: "the same, and the sentinels track the old master as a replica",
		voteCase: voteCase{
			masters: []string{voteOld, voteNew}, slaves: []string{voteReplica}, tracked: []string{voteOld, voteReplica},
			sentinels: []map[string]string{names(voteNew, "7"), names(voteNew, "7"), names(voteNew, "7")},
		},
		wantStatus: voteNew,
	},
	{
		name: "two masters, the sentinels disagree: nothing is changed",
		voteCase: voteCase{
			masters: []string{voteOld, voteNew}, slaves: []string{voteReplica},
			sentinels: []map[string]string{names(voteNew, "8"), names(voteOld, "7"), names(voteOld, "7")},
		},
		wantStatus: voteOld,
	},
	{
		// The RedisSentinel controller points the sentinels at the master with the replica.
		name: "two masters, the sentinels name a replica of one of them: nothing is changed",
		voteCase: voteCase{
			masters: []string{voteOld, voteNew}, slaves: []string{voteReplica},
			sentinels: []map[string]string{names(voteReplica, "7"), names(voteReplica, "7"), names(voteReplica, "7")},
		},
		wantStatus: voteOld,
	},
	{
		name: "all pods replaced at once: two masters without copies, the sentinels name a replica: it is promoted",
		voteCase: voteCase{
			masters: []string{voteOld, voteReplica}, slaves: []string{voteNew}, noCopies: true, tracked: []string{voteOld, voteReplica},
			sentinels: []map[string]string{names(voteNew, "3"), names(voteNew, "3"), names(voteOld, "2")},
		},
		wantLinkTo: voteNew, wantStatus: voteNew,
	},
	{
		name: "the same, and that replica holds no keys: a master that holds data",
		voteCase: voteCase{
			masters: []string{voteOld, voteReplica}, slaves: []string{voteNew}, noCopies: true, empty: []string{voteOld, voteNew},
			sentinels: []map[string]string{names(voteNew, "3"), names(voteNew, "3"), names(voteNew, "3")},
		},
		wantLinkTo: voteReplica, wantStatus: voteNew,
	},
	{
		name: "the same during a failover: nothing is changed",
		voteCase: voteCase{
			masters: []string{voteOld, voteReplica}, slaves: []string{voteNew}, noCopies: true,
			sentinels: []map[string]string{
				names(voteNew, "3"), names(voteNew, "3"),
				{"ip": voteIPs[voteNew], "port": "6379", "config-epoch": "3", "flags": "master,failover_in_progress"},
			},
		},
		wantStatus: voteOld,
	},
	{
		name: "two masters, one sentinel is down, the two others agree",
		voteCase: voteCase{
			masters: []string{voteOld, voteNew}, slaves: []string{voteReplica}, unreachable: 1,
			sentinels: []map[string]string{names(voteNew, "7"), names(voteNew, "7"), nil},
		},
		wantLinkTo: voteNew, wantStatus: voteNew,
	},
	{
		name:       "no sentinel: the master with replicas",
		voteCase:   voteCase{masters: []string{voteOld, voteNew}, slaves: []string{voteReplica}},
		wantLinkTo: voteOld, wantStatus: voteOld,
	},
	{
		name: "one sentinel holds the address of a gone pod in the newest epoch, the others name the same pod",
		voteCase: voteCase{
			masters: []string{voteOld, voteNew}, slaves: []string{voteReplica},
			sentinels: []map[string]string{names(voteGone, "8"), names(voteNew, "7"), names(voteNew, "7")},
		},
		wantLinkTo: voteNew, wantStatus: voteNew,
	},
	{
		name: "the same with a single master: status and labels do not wait for the gone pod",
		voteCase: voteCase{
			masters: []string{voteNew}, slaves: []string{voteReplica, voteOld},
			sentinels: []map[string]string{names(voteGone, "8"), names(voteNew, "7"), names(voteNew, "7")},
		},
		wantStatus: voteNew,
	},
	{
		name: "two sentinels restarted, the third knows the master",
		voteCase: voteCase{
			masters: []string{voteOld, voteNew}, slaves: []string{voteReplica},
			sentinels: []map[string]string{names(voteNew, "7"), nil, nil},
		},
		wantLinkTo: voteNew, wantStatus: voteNew,
	},
	{
		name: "failover after the roles were read: replicas are not attached to the old master again",
		voteCase: voteCase{
			masters: []string{voteOld}, slaves: []string{voteReplica, voteNew}, drifted: []string{voteNew},
			sentinels: []map[string]string{names(voteNew, "8"), names(voteNew, "8"), names(voteNew, "8")},
		},
		wantStatus: voteOld,
	},
	{
		name: "failover finished: the replicas are kept on the new master",
		voteCase: voteCase{
			masters: []string{voteNew}, slaves: []string{voteReplica, voteOld}, drifted: []string{voteOld},
			sentinels: []map[string]string{names(voteNew, "8"), names(voteNew, "8"), names(voteNew, "8")},
		},
		wantLinkTo: voteNew, wantStatus: voteNew,
	},
	{
		name:       "first start: every pod is a master and the sentinels know none",
		voteCase:   voteCase{masters: allVotePods, sentinels: []map[string]string{nil, nil, nil}},
		wantLinkTo: voteOld, wantStatus: voteOld,
	},
	{
		name:       "all pods were lost: only the first sentinel is back and waits for a master",
		voteCase:   voteCase{masters: allVotePods, sentinels: []map[string]string{nil}},
		wantLinkTo: voteOld, wantStatus: voteOld,
	},
	{
		name:       "no sentinel pod exists yet",
		voteCase:   voteCase{masters: allVotePods, sentinels: []map[string]string{}},
		wantLinkTo: voteOld, wantStatus: voteOld,
	},
	{
		name:       "several masters and no sentinel can be asked: nothing is changed",
		voteCase:   voteCase{masters: allVotePods, sentinels: []map[string]string{nil, nil, nil}, unreachable: 3},
		wantStatus: voteOld,
	},
	{
		name: "no master left: the pod the sentinels name is promoted, not the recorded one",
		voteCase: voteCase{
			slaves:    allVotePods,
			sentinels: []map[string]string{names(voteNew, "8"), names(voteNew, "8"), names(voteNew, "8")},
		},
		wantLinkTo: voteNew,
	},
	{
		name:       "no master left, two sentinels restarted: the pod the third names is promoted",
		voteCase:   voteCase{slaves: allVotePods, sentinels: []map[string]string{names(voteNew, "8"), nil, nil}},
		wantLinkTo: voteNew,
	},
	{
		name:     "no master left and the sentinels disagree: nobody is promoted",
		voteCase: voteCase{slaves: allVotePods, sentinels: []map[string]string{names(voteNew, "8"), names(voteOld, "7"), names(voteOld, "7")}},
		// The recorded master stays until the sentinels agree.
		wantStatus: voteOld,
	},
}

func TestReconcileRedisFollowsStandaloneSentinels(t *testing.T) {
	for _, tt := range standaloneSentinelCases {
		t.Run(tt.name, func(t *testing.T) {
			got := reconcileVote(t, tt.voteCase)
			assert.Equal(t, tt.wantLinkTo, got.linkedTo, "linked to")
			assert.Equal(t, tt.wantStatus, got.status, "recorded master")
		})
	}
}

// A replaced pod comes back as a master. One Sentinel that does not answer must not keep it out.
func TestReconcileAttachesANewPodWithAQuorumOfTheSentinels(t *testing.T) {
	for _, tt := range []struct {
		refusing, unreachable int
		want                  string
	}{{0, 0, voteOld}, {1, 0, voteOld}, {0, 1, voteOld}, {2, 0, ""}, {3, 0, ""}, {1, 1, ""}, {0, 2, ""}} {
		t.Run(fmt.Sprintf("%d refuse, %d are down", tt.refusing, tt.unreachable), func(t *testing.T) {
			got := reconcileVote(t, voteCase{
				masters: []string{voteOld, voteNew}, slaves: []string{voteReplica},
				sentinels: []map[string]string{names(voteOld, "7"), names(voteOld, "7"), names(voteOld, "7")},
				refusing:  tt.refusing, unreachable: tt.unreachable,
			})
			assert.Equal(t, tt.want, got.linkedTo)
			assert.Equal(t, voteOld, got.status)
		})
	}
}

// Every replica is attached, so upstream repairs nothing, but some have another address of the master.
func TestReconcileEnforcesTheMasterAddress(t *testing.T) {
	slaves := []string{voteReplica, voteNew}
	onlyMaster := func(sentinels []map[string]string, unreachable int) voteCase {
		return voteCase{masters: []string{voteOld}, slaves: slaves, drifted: []string{voteReplica}, sentinels: sentinels, unreachable: unreachable}
	}
	agreed := []map[string]string{names(voteOld, "7"), names(voteOld, "7"), names(voteOld, "7")}
	for _, tt := range []struct {
		name string
		voteCase
		want bool
	}{
		{"no sentinel", onlyMaster(nil, 0), true},
		{"all sentinels agree", onlyMaster(agreed, 0), true},
		{"a quorum agrees, one sentinel is down", onlyMaster(agreed, 1), true},
		{"one sentinel names the master, two are down", onlyMaster(agreed, 2), false},
		{"no sentinel can be asked", onlyMaster(agreed, 3), true},
		{"the sentinels name another pod", onlyMaster([]map[string]string{names(voteNew, "8"), names(voteNew, "8"), names(voteNew, "8")}, 0), false},
		{"no replica drifted", voteCase{masters: []string{voteOld}, slaves: slaves, sentinels: agreed}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := reconcileVote(t, tt.voteCase)
			if !tt.want {
				assert.Empty(t, got.linkedTo)
				return
			}
			assert.Equal(t, voteOld, got.linkedTo)
			assert.Equal(t, []string{voteOld, voteReplica}, got.targets, "a replica that did not drift is not touched")
			assert.Equal(t, voteOld, got.master, "labels are written in the same round")
		})
	}
}

// The same with the embedded sentinels, which upstream leaves alone while all replicas are attached.
func TestReconcileEnforcesTheMasterAddressWithEmbeddedSentinel(t *testing.T) {
	for _, tt := range []struct {
		name, monitored string
		want            [][]string
	}{
		{"the sentinels confirm the master", masterIP, [][]string{{pod1, pod0}}},
		{"the sentinels name another pod", "10.0.0.10", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newRecoveryFixture(t)
			f.setAttachedSlaves(t, 2)
			for _, fields := range f.sentinel {
				fields["ip"] = tt.monitored
			}
			f.DriftedReplicas = func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, string, []string, bool) ([]string, error) {
				return []string{pod0}, nil
			}
			f.reconcile(t)
			assert.Equal(t, tt.want, f.writes)
		})
	}
}
