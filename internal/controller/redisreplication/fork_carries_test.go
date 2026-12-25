package redisreplication

// FORK: behaviours this fork adds on top of upstream. Each test fails if its fix is taken out.

import (
	"context"
	"testing"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/k8sutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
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

func noDrift(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, string, []string, bool) ([]string, error) {
	return nil, nil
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

// A promoted pod that holds no keys while another replica does would lose the data, and refusing it would
// never end, because no replica gets writes: a pod that holds data is promoted.
func TestForkTotalMasterLossPromotesAPodThatHoldsData(t *testing.T) {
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
	require.Len(t, calls, 1)
	assert.Equal(t, forkPod0, calls[0].master)
}

// A stale Status.MasterNode naming a pod that is NOT among the observed replicas must not be
// promoted — same class of hole the split-brain branch was hardened against.
func TestReconcileRedisIgnoresStaleStatusMasterNotAmongReplicas(t *testing.T) {
	var gotMaster string
	r := &Reconciler{
		Client:  emptyCtrlClient(),
		Checker: keyCountsOf(map[string]int64{forkPod0: 1, forkPodA: 1, forkPodB: 1}),
		K8sClient: fake.NewSimpleClientset(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "example-replication-9", Namespace: "default"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}),
		RedisReplicationTopology: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication) (k8sutils.RedisReplicationTopology, error) {
			// NOBODY is a master
			return k8sutils.RedisReplicationTopology{
				Masters: nil,
				Slaves:  []string{"example-replication-0", "example-replication-1", "example-replication-2"},
			}, nil
		},
		RedisReplicationRealMaster: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string {
			return ""
		},
		CreateRedisReplicationLink: func(_ context.Context, _ kubernetes.Interface, _ *rrvb2.RedisReplication, _ []string, realMaster string) error {
			gotMaster = realMaster
			return nil
		},
	}

	instance := newReplicationInstanceForTest()
	instance.Status.MasterNode = "example-replication-9" // running, but NOT one of the replicas

	_, err := r.reconcileRedis(context.Background(), instance, nil)
	require.NoError(t, err)
	assert.Equal(t, "example-replication-0", gotMaster,
		"must fall back to an observed replica, never elect a pod outside the set")
}

// Regression: a STALE Status.MasterNode naming a pod that is now a SLAVE must
// never be elected. IsPodRunning alone does not catch it — the pod is running fine, it is simply
// not a master. Electing it would SLAVEOF every real master onto a slave, leaving ZERO masters;
// the next reconcile sees len(masterNodes)==0, neither branch fires, and the set is permanently
// wedged — strictly worse than the split-brain being repaired.
func TestReconcileRedisNeverElectsAStaleStatusMasterThatIsNowASlave(t *testing.T) {
	createCalled := false
	var gotMaster string
	r := &Reconciler{
		Client:  emptyCtrlClient(),
		Checker: keyCountsOf(map[string]int64{forkPod0: 1, forkPodA: 1, forkPodB: 1}),
		K8sClient: fake.NewSimpleClientset(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "example-replication-2", Namespace: "default"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}),
		RedisReplicationTopology: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication) (k8sutils.RedisReplicationTopology, error) {
			return k8sutils.RedisReplicationTopology{
				Masters: []string{"example-replication-0", "example-replication-1"},
				Slaves:  []string{"example-replication-2"},
			}, nil
		},
		RedisReplicationRealMaster: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string {
			return ""
		},
		AttachedReplicasKnown: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) bool {
			return true
		},
		CreateRedisReplicationLink: func(_ context.Context, _ kubernetes.Interface, _ *rrvb2.RedisReplication, _ []string, realMaster string) error {
			createCalled = true
			gotMaster = realMaster
			return nil
		},
	}

	instance := newReplicationInstanceForTest()
	// Status remembers a pod that has since come back as a replica (the live incident mechanism:
	// it restarted holding `replicaof <recycled-IP>` in its emptyDir conf).
	instance.Status.MasterNode = "example-replication-2"

	result, err := r.reconcileRedis(context.Background(), instance, nil)

	require.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)
	assert.True(t, createCalled)
	assert.NotEqual(t, "example-replication-2", gotMaster, "must never elect a pod that is not an observed master")
	assert.Contains(t, []string{"example-replication-0", "example-replication-1"}, gotMaster)
}

// Regression: TOTAL MASTER LOSS — no pod reports role:master but replicas exist (the previous
// master's Pod IP was recycled). Neither the >1 nor the ==1 branch fires, and Sentinel may still
// consider the stale master "up", so without a ==0 branch the set stays master-less forever.
func TestReconcileRedisPromotesAReplicaWhenNoMasterRemains(t *testing.T) {
	createCalled := false
	var gotPods []string
	var gotMaster string
	r := &Reconciler{
		Client:    emptyCtrlClient(),
		Checker:   keyCountsOf(map[string]int64{forkPod0: 1, forkPodA: 1, forkPodB: 1}),
		K8sClient: fake.NewSimpleClientset(),
		RedisReplicationTopology: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication) (k8sutils.RedisReplicationTopology, error) {
			// NOBODY is a master
			return k8sutils.RedisReplicationTopology{
				Masters: nil,
				Slaves:  []string{"example-replication-0", "example-replication-1", "example-replication-2"},
			}, nil
		},
		RedisReplicationRealMaster: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string {
			return ""
		},
		CreateRedisReplicationLink: func(_ context.Context, _ kubernetes.Interface, _ *rrvb2.RedisReplication, pods []string, realMaster string) error {
			createCalled = true
			gotPods = append([]string{}, pods...)
			gotMaster = realMaster
			return nil
		},
	}

	result, err := r.reconcileRedis(context.Background(), newReplicationInstanceForTest(), nil)

	require.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)
	assert.True(t, createCalled, "a master-less set must promote a replica")
	assert.Equal(t, "example-replication-0", gotMaster)
	assert.ElementsMatch(t, []string{"example-replication-0", "example-replication-1", "example-replication-2"}, gotPods)
}

// The partial-view guard must STILL hold: an incomplete topology (fewer observed pods than
// Spec.Size) never elects a master, even with orphaned replicas present.
func TestReconcileRedisStillSkipsWhenTopologyIncompleteWithOrphanedReplica(t *testing.T) {
	createCalled := false
	r := &Reconciler{
		Client:    emptyCtrlClient(),
		Checker:   keyCountsOf(map[string]int64{forkPod0: 1, forkPodA: 1, forkPodB: 1}),
		K8sClient: fake.NewSimpleClientset(),
		RedisReplicationTopology: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication) (k8sutils.RedisReplicationTopology, error) {
			// An orphaned replica IS present, but one pod could not be observed.
			return k8sutils.RedisReplicationTopology{
				Masters: []string{"example-replication-0", "example-replication-1"},
				Slaves:  []string{"example-replication-2"},
				// Unobserved is what makes Complete() false now; the old tests expressed
				// incompleteness as observedPods < Spec.Size (upstream 04f98953 changed this).
				Unobserved: []string{"example-replication-3"},
			}, nil
		},
		RedisReplicationRealMaster: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string {
			return ""
		},
		AttachedReplicasKnown: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) bool {
			return true
		},
		CreateRedisReplicationLink: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string, string) error {
			createCalled = true
			return nil
		},
	}

	instance := newReplicationInstanceForTest()
	instance.Spec.Size = ptr.To(int32(4)) // expect 4, observe 3 => incomplete view
	result, err := r.reconcileRedis(context.Background(), instance, nil)

	require.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)
	assert.False(t, createCalled, "incomplete topology must never elect a master")
}

// Regression: 2 masters + an ORPHANED replica (one that self-reports role:slave but is attached
// to nothing live, e.g. left on `replicaof <recycled-IP>` after a master reschedule) must still
// elect a master and re-stitch replication.
//
// Before the fix the fallback chain was additionally gated on len(slaveNodes)==0, so this exact
// shape — seen with 2 masters + 1 replica of a gone address — skipped the whole
// election and logged "current master could not be identified" every 30s indefinitely. The
// topology here is COMPLETE (3 observed == Spec.Size 3), so the partial-view guard must not fire.
func TestReconcileRedisElectsMasterWhenSplitBrainHasOnlyOrphanedReplicas(t *testing.T) {
	createCalled := false
	var gotPods []string
	var gotMaster string
	r := &Reconciler{
		Client:    emptyCtrlClient(),
		Checker:   keyCountsOf(map[string]int64{forkPod0: 1, forkPodA: 1, forkPodB: 1}),
		K8sClient: fake.NewSimpleClientset(),
		RedisReplicationTopology: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication) (k8sutils.RedisReplicationTopology, error) {
			// self-reports slave, but no master has it attached (RealMaster below returns "")
			return k8sutils.RedisReplicationTopology{
				Masters: []string{"example-replication-0", "example-replication-1"},
				Slaves:  []string{"example-replication-2"},
			}, nil
		},
		RedisReplicationRealMaster: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string {
			return "" // no master has connected_slaves > 0
		},
		AttachedReplicasKnown: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) bool {
			return true // every master's replica count was readable => "" is a genuine zero
		},
		CreateRedisReplicationLink: func(_ context.Context, _ kubernetes.Interface, _ *rrvb2.RedisReplication, pods []string, realMaster string) error {
			createCalled = true
			gotPods = append([]string{}, pods...)
			gotMaster = realMaster
			return nil
		},
	}

	result, err := r.reconcileRedis(context.Background(), newReplicationInstanceForTest(), nil)

	require.NoError(t, err)
	assert.Equal(t, ctrl.Result{}, result)
	assert.True(t, createCalled, "expected replication re-stitch to run; an orphaned replica must not block master election")
	assert.ElementsMatch(t, []string{"example-replication-0", "example-replication-1"}, gotPods)
	// Status.MasterNode is empty and the fake client cannot reach redis for a best-offset probe,
	// so the last-resort bootstrap applies: masterNodes[0].
	assert.Equal(t, "example-replication-0", gotMaster)
}
