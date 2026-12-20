package redisreplication

// FORK carries (apexanalytix): behaviours this fork adds on top of upstream 7dd3f3dc. Each test
// fails if its carry is reverted.

import (
	"context"
	"testing"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
)

type linkCall struct {
	pods   []string
	master string
}

func recordLinks(calls *[]linkCall) func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string, string) error {
	return func(_ context.Context, _ kubernetes.Interface, _ *rrvb2.RedisReplication, pods []string, master string) error {
		*calls = append(*calls, linkCall{append([]string{}, pods...), master})
		return nil
	}
}

func knownAttached(known bool) func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) bool {
	return func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) bool { return known }
}

const (
	forkPod0 = "example-replication-0"
	forkPodA = "example-replication-1"
	forkPodB = "example-replication-2"
)

// Two masters plus one orphaned replica, no master with an attached replica and no Sentinel
// election: upstream's len(Slaves)==0 gate skips the bootstrap forever. With every replica count
// read, the recorded master is elected and the other master is re-pointed at it.
func TestForkSplitBrainWithOrphanedReplicaElectsRecordedMaster(t *testing.T) {
	inst := newReplicationInstanceForTest()
	inst.Status.MasterNode = forkPodA
	var calls []linkCall
	r := &Reconciler{
		Client:                     emptyCtrlClient(),
		K8sClient:                  fake.NewSimpleClientset(newRunningPodForTest(inst.Namespace, forkPodA, "10.0.0.11", nil, true)),
		RedisReplicationTopology:   topologyOf([]string{forkPod0, forkPodA}, []string{forkPodB}, nil),
		RedisReplicationRealMaster: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string { return "" },
		AttachedReplicasKnown:      knownAttached(true),
		Checker:                    keyCountsOf(map[string]int64{forkPod0: 5, forkPodA: 5}),
		CreateRedisReplicationLink: recordLinks(&calls),
	}
	_, err := r.reconcileRedis(context.Background(), inst, nil)
	require.NoError(t, err)
	require.Len(t, calls, 1)
	assert.Equal(t, forkPodA, calls[0].master)
	assert.ElementsMatch(t, []string{forkPod0, forkPodA}, calls[0].pods)
}

// The same state with an UNREADABLE replica count must not elect: realMaster=="" may then hide
// a healthy master/replica link, and electing another master would resync away its writes.
func TestForkSplitBrainDoesNotElectWhenReplicaCountsAreUnknown(t *testing.T) {
	inst := newReplicationInstanceForTest()
	inst.Status.MasterNode = forkPodA
	var calls []linkCall
	r := &Reconciler{
		Client:                     emptyCtrlClient(),
		K8sClient:                  fake.NewSimpleClientset(newRunningPodForTest(inst.Namespace, forkPodA, "10.0.0.11", nil, true)),
		RedisReplicationTopology:   topologyOf([]string{forkPod0, forkPodA}, []string{forkPodB}, nil),
		RedisReplicationRealMaster: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string { return "" },
		AttachedReplicasKnown:      knownAttached(false),
		Checker:                    keyCountsOf(map[string]int64{forkPod0: 5, forkPodA: 5}),
		CreateRedisReplicationLink: recordLinks(&calls),
	}
	_, err := r.reconcileRedis(context.Background(), inst, nil)
	require.NoError(t, err)
	assert.Empty(t, calls)
}

// Total master loss: every pod reports role:slave. Upstream only clears status; the fork promotes
// the recorded master (still an observed, running replica) and re-points the others at it.
func TestForkTotalMasterLossPromotesRecordedReplica(t *testing.T) {
	inst := newReplicationInstanceForTest()
	inst.Status.MasterNode = forkPodA
	var calls []linkCall
	r := &Reconciler{
		Client:                     emptyCtrlClient(),
		K8sClient:                  fake.NewSimpleClientset(newRunningPodForTest(inst.Namespace, forkPodA, "10.0.0.11", nil, true)),
		RedisReplicationTopology:   topologyOf(nil, []string{forkPod0, forkPodA, forkPodB}, nil),
		RedisReplicationRealMaster: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string { return "" },
		Checker:                    keyCountsOf(map[string]int64{forkPod0: 5, forkPodA: 5, forkPodB: 5}),
		CreateRedisReplicationLink: recordLinks(&calls),
	}
	_, err := r.reconcileRedis(context.Background(), inst, nil)
	require.NoError(t, err)
	require.Len(t, calls, 1)
	assert.Equal(t, forkPodA, calls[0].master)
	assert.ElementsMatch(t, []string{forkPod0, forkPodA, forkPodB}, calls[0].pods)
}

// Never promote from a partial view: an unobserved pod may still be the serving master.
func TestForkTotalMasterLossSkipsPromotionWhenTopologyIsIncomplete(t *testing.T) {
	inst := newReplicationInstanceForTest()
	inst.Status.MasterNode = forkPodA
	var calls []linkCall
	r := &Reconciler{
		Client:                     emptyCtrlClient(),
		K8sClient:                  fake.NewSimpleClientset(newRunningPodForTest(inst.Namespace, forkPodA, "10.0.0.11", nil, true)),
		RedisReplicationTopology:   topologyOf(nil, []string{forkPod0, forkPodA}, []string{forkPodB}),
		RedisReplicationRealMaster: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string { return "" },
		Checker:                    keyCountsOf(map[string]int64{forkPod0: 5, forkPodA: 5, forkPodB: 5}),
		CreateRedisReplicationLink: recordLinks(&calls),
	}
	_, err := r.reconcileRedis(context.Background(), inst, nil)
	require.NoError(t, err)
	assert.Empty(t, calls)
}

// A promoted pod that holds no keys while another replica does is refused (upstream's empty-master
// guard still applies to the promotion).
func TestForkTotalMasterLossRefusesEmptyPromotionTarget(t *testing.T) {
	inst := newReplicationInstanceForTest()
	inst.Status.MasterNode = forkPodA
	var calls []linkCall
	r := &Reconciler{
		Client:                     emptyCtrlClient(),
		K8sClient:                  fake.NewSimpleClientset(newRunningPodForTest(inst.Namespace, forkPodA, "10.0.0.11", nil, true)),
		RedisReplicationTopology:   topologyOf(nil, []string{forkPod0, forkPodA, forkPodB}, nil),
		RedisReplicationRealMaster: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string { return "" },
		Checker:                    keyCountsOf(map[string]int64{forkPod0: 5, forkPodA: 0, forkPodB: 5}),
		CreateRedisReplicationLink: recordLinks(&calls),
	}
	_, err := r.reconcileRedis(context.Background(), inst, nil)
	require.NoError(t, err)
	assert.Empty(t, calls)
}
