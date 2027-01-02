package redisreplication

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/configmap"
	redishealer "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/service"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/statefulset"
	intctrlutil "github.com/OT-CONTAINER-KIT/redis-operator/internal/controllerutil"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/envs"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/k8sutils"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	RedisReplicationFinalizer = "redisReplicationFinalizer"
	masterGroupName           = "mymaster"
)

// Reconciler reconciles a RedisReplication object
type Reconciler struct {
	client.Client
	k8sutils.StatefulSet
	recoveryProbe                  replicationProbe
	Healer                         redishealer.Healer
	Checker                        redishealer.Checker
	K8sClient                      kubernetes.Interface
	RedisReplicationTopology       func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication) (k8sutils.RedisReplicationTopology, error)
	RedisReplicationRealMaster     func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string
	RedisReplicationAttachedSlaves func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, string) int
	CreateRedisReplicationLink     func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string, string) error
	AttachedReplicasKnown          func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) bool
	DriftedReplicas                func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, string, []string, bool) ([]string, error)
	ConfigureSentinel              func(context.Context, *rrvb2.RedisReplication, string) error
	sentinelClient                 redis.Client
	Recorder                       record.EventRecorder // FORK
	emptyMasters                   sync.Map             // FORK: the emptyMasterRecord of each set
	parkedSets                     sync.Map             // FORK: the parkedRecord of each set with the start guard
	unguardedSets                  sync.Map             // FORK: the refusedRecord of each set that cannot have the start guard
	rollouts                       sync.Map             // FORK: the rolloutRecord of each set that is being renewed
	unrolledSets, heldSets         sync.Map             // FORK: the refusedRecord of each set without the safe rollout it wants, and of each held one
	now                            func() time.Time     // FORK: time.Now when nil
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	instance := &rrvb2.RedisReplication{}

	err := r.Get(ctx, req.NamespacedName, instance)
	if err != nil {
		return intctrlutil.RequeueECheck(ctx, err, "failed to get RedisReplication instance")
	}

	if k8sutils.IsDeleted(instance) {
		// FORK: no alarm for a set that is gone.
		r.emptyMasters.Delete(req.NamespacedName)
		r.forgetParkedSet(req.NamespacedName)
		r.unguardedSets.Delete(req.NamespacedName)
		r.unrolledSets.Delete(req.NamespacedName)
		r.heldSets.Delete(req.NamespacedName)
		r.forgetRollout(req.NamespacedName)
		monitoring.RedisReplicationEmptyMasterRefused.DeleteLabelValues(req.Namespace, req.Name)
		if err := k8sutils.HandleRedisReplicationFinalizer(ctx, r.Client, instance, RedisReplicationFinalizer); err != nil {
			return intctrlutil.RequeueE(ctx, err, "")
		}
		return intctrlutil.Reconciled()
	}

	if common.ShouldSkipReconcile(ctx, instance) {
		return intctrlutil.Reconciled()
	}

	again, skip := r.watchMaster(ctx, instance)
	if skip {
		r.rolloutStalled(ctx, instance, nil)
		return intctrlutil.RequeueAfter(ctx, again, "looking at the master only")
	}

	return r.runSteps(ctx, instance, again, r.steps())
}

func (r *Reconciler) steps() []reconciler {
	return []reconciler{
		{typ: "finalizer", rec: r.countingRollout(r.reconcileFinalizer)},
		{typ: "resources", rec: r.countingRollout(r.reconcileResources)},
		{typ: "replication", rec: r.countingRollout(r.reconcileReplication)},
		{typ: "rollout", rec: r.rollOut}, // FORK: last, when the links and the label of the master are right
	}
}

func (r *Reconciler) runSteps(ctx context.Context, instance *rrvb2.RedisReplication, again time.Duration, steps []reconciler) (ctrl.Result, error) {
	for _, reconciler := range steps {
		result, err := reconciler.rec(ctx, instance)
		if err != nil {
			return intctrlutil.RequeueE(ctx, err, "")
		}
		if result.Requeue {
			return sooner(result, again), nil
		}
	}

	return intctrlutil.RequeueAfter(ctx, cmp.Or(again, time.Second*30), "")
}

type replicationRound struct {
	observation           *redishealer.SentinelObservation
	demotionPending       bool
	retiredSentinelMaster bool
	recheck               func(bool) (*redishealer.SentinelObservation, error)
	masterToMonitor       string
}

func (r *Reconciler) reconcileReplication(ctx context.Context, instance *rrvb2.RedisReplication) (ctrl.Result, error) {
	obs, err := r.observeSentinels(ctx, instance, false)
	if err != nil {
		return intctrlutil.RequeueE(ctx, err, "could not observe linked Sentinel")
	}
	round := replicationRound{observation: obs, recheck: func(readReplicas bool) (*redishealer.SentinelObservation, error) {
		return r.observeSentinels(ctx, instance, readReplicas)
	}}
	if result, err := r.settleMaster(ctx, instance, &round); err != nil || result.Requeue {
		return result, err
	}
	result, err := r.reconcileRedisLinks(ctx, instance, &round)
	if err != nil || result.Requeue {
		return result, err
	}
	configErr := r.configureReplicationSentinel(ctx, instance, round.masterToMonitor, round.observation)
	result, statusErr := r.reconcileStatus(ctx, instance, round.observation)
	if err := errors.Join(configErr, statusErr); err != nil || result.Requeue {
		return result, err
	}
	if round.demotionPending {
		return intctrlutil.RequeueAfter(ctx, 5*time.Second, "waiting for Sentinel to demote returning masters")
	}
	return intctrlutil.Reconciled()
}

// UpdateRedisReplicationMaster records masterNode as the master of the
// replication. An empty masterNode means no master was identified in this
// reconcile, which the RedisReplicationHasMaster gauge reports either way.
//
// Whether the recorded master is then cleared depends on why none was
// identified. masterAbsent says every pod was observed and none of them is a
// master: that is conclusive, and a recorded master that is provably not the
// master must not feed the bootstrap election or the sentinel controller's
// fallback, so it is cleared. Anything else - pods that could not be probed, or
// masters that could not be told apart - is not evidence that the recorded
// master changed, so the last known master is kept for those fallbacks.
func (r *Reconciler) UpdateRedisReplicationMaster(ctx context.Context, instance *rrvb2.RedisReplication, masterNode string, masterAbsent bool) error {
	if masterNode == "" {
		monitoring.RedisReplicationHasMaster.WithLabelValues(instance.Namespace, instance.Name).Set(0)
	} else {
		monitoring.RedisReplicationHasMaster.WithLabelValues(instance.Namespace, instance.Name).Set(1)
	}

	if masterNode == "" && instance.Status.MasterNode != "" {
		if masterAbsent {
			log.FromContext(ctx).Info("Every pod answered and none is a master, clearing the recorded master node",
				"statusMasterNode", instance.Status.MasterNode)
		} else {
			log.FromContext(ctx).Info("No master identified in a partial or ambiguous view, keeping the last known master node",
				"statusMasterNode", instance.Status.MasterNode)
			masterNode = instance.Status.MasterNode
		}
	}

	connectionInfo := instance.GetConnectionInfo(envs.GetServiceDNSDomain())

	if instance.Status.MasterNode == masterNode && connectionInfoEqual(instance.Status.ConnectionInfo, connectionInfo) {
		return nil
	}

	if instance.Status.MasterNode != masterNode {
		monitoring.RedisReplicationMasterRoleChangesTotal.WithLabelValues(instance.Namespace, instance.Name).Inc()
		logger := log.FromContext(ctx)
		logger.Info("Updating master node",
			"previous", instance.Status.MasterNode,
			"new", masterNode)
	}
	return r.updateStatus(ctx, instance, rrvb2.RedisReplicationStatus{
		MasterNode:     masterNode,
		ConnectionInfo: connectionInfo,
		StartGuard:     instance.Status.StartGuard,
		RolloutHeld:    instance.Status.RolloutHeld,
	})
}

func connectionInfoEqual(a, b *rrvb2.ConnectionInfo) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Host == b.Host && a.Port == b.Port && a.MasterName == b.MasterName
}

func (r *Reconciler) redisReplicationTopology(ctx context.Context, instance *rrvb2.RedisReplication) (k8sutils.RedisReplicationTopology, error) {
	if r.RedisReplicationTopology != nil {
		return r.RedisReplicationTopology(ctx, r.K8sClient, instance)
	}
	return k8sutils.GetRedisReplicationTopology(ctx, r.K8sClient, instance)
}

func (r *Reconciler) redisReplicationRealMaster(ctx context.Context, instance *rrvb2.RedisReplication, masterPods []string) string {
	if r.RedisReplicationRealMaster != nil {
		return r.RedisReplicationRealMaster(ctx, r.K8sClient, instance, masterPods)
	}
	return k8sutils.GetRedisReplicationRealMaster(ctx, r.K8sClient, instance, masterPods)
}

func (r *Reconciler) ensureMasterHoldsData(ctx context.Context, instance *rrvb2.RedisReplication, pods []string, realMaster string) error {
	if r.Checker == nil {
		return fmt.Errorf("no checker configured, cannot verify that master %s holds data", realMaster)
	}
	keyCounts, err := r.Checker.GetReplicationKeyCounts(ctx, instance, pods)
	if err != nil {
		return err
	}
	return verifyMasterKeyCounts(realMaster, pods, keyCounts)
}

func verifyMasterKeyCounts(realMaster string, pods []string, keyCounts map[string]int64) error {
	masterKeys, ok := keyCounts[realMaster]
	if !ok {
		return fmt.Errorf("key count of master %s could not be read", realMaster)
	}
	if masterKeys > 0 {
		return nil
	}
	var podsHoldingData, podsUnknown []string
	for _, pod := range pods {
		if pod == realMaster {
			continue
		}
		keys, ok := keyCounts[pod]
		switch {
		case !ok:
			podsUnknown = append(podsUnknown, pod)
		case keys > 0:
			podsHoldingData = append(podsHoldingData, pod)
		}
	}
	if len(podsHoldingData) == 0 && len(podsUnknown) == 0 {
		return nil
	}
	return &emptyMasterError{master: realMaster, holdingData: podsHoldingData, unknown: podsUnknown}
}

// emptyMasterError is returned when the master holds no keys while other pods
// hold data or could not be probed.
type emptyMasterError struct {
	master      string
	holdingData []string
	unknown     []string
}

func (e *emptyMasterError) Error() string {
	return fmt.Sprintf("master %s holds no keys while pods %v hold data and %v could not be probed, refusing to replicate from it; "+
		"to recover, run REPLICAOF NO ONE on a pod that holds data, then REPLICAOF <its address> 6379 on %s, and the operator will attach the rest",
		e.master, e.holdingData, e.unknown, e.master)
}

const (
	// replicationLinkRetryInterval is how soon a failed replication link is
	// retried, e.g. when the master was reached at the old address of a pod
	// being recreated. The replicas stay detached until it succeeds.
	replicationLinkRetryInterval = 10 * time.Second
	// emptyMasterRetryInterval is how often an empty master the operator
	// refuses to replicate from is checked again: that takes a manual fix.
	emptyMasterRetryInterval = 60 * time.Second
)

// replicationLinkRetry returns when to retry after createRedisReplicationLink failed with err.
func replicationLinkRetry(err error) time.Duration {
	if errors.Is(err, redishealer.ErrSentinelUnconverged) || errors.Is(err, redishealer.ErrElectedMasterUnverified) {
		return 5 * time.Second
	}
	var empty *emptyMasterError
	if errors.As(err, &empty) {
		return emptyMasterRetryInterval
	}
	return replicationLinkRetryInterval
}

func (r *Reconciler) createRedisReplicationLink(ctx context.Context, instance *rrvb2.RedisReplication, candidates, targets []string, realMaster string) error {
	if err := r.ensureMasterHoldsData(ctx, instance, candidates, realMaster); err != nil {
		return err
	}
	if r.CreateRedisReplicationLink != nil {
		return r.CreateRedisReplicationLink(ctx, r.K8sClient, instance, targets, realMaster)
	}
	linkByHostname, err := r.linkReplicationByHostname(ctx, instance)
	if err != nil {
		return err
	}
	return k8sutils.CreateMasterSlaveReplication(ctx, r.K8sClient, instance, targets, realMaster, linkByHostname)
}

// linkReplicationByHostname reports whether replicas are linked by the stable DNS name of the master
// pod. A Sentinel that does not resolve hostnames would point the replicas back at an IP.
func (r *Reconciler) linkReplicationByHostname(ctx context.Context, inst *rrvb2.RedisReplication) (bool, error) {
	if inst.EnableSentinel() {
		return inst.Spec.Sentinel.ResolveHostnames == "yes", nil
	}
	rs, err := r.linkedStandaloneSentinel(ctx, inst)
	if err != nil {
		return false, err
	}
	// FORK: without a Sentinel nothing sets the address back to an IP, and a hostname still names the
	// master after its pod got a new IP.
	if rs == nil {
		return true, nil
	}
	return rs.Spec.RedisSentinelConfig.ResolveHostnames == "yes", nil
}

// attachedReplicasKnown reports whether every observed master's connected_slaves count was
// actually readable (FORK). A failed INFO probe and a genuine zero both make
// redisReplicationRealMaster return "", and only the latter is safe to elect a new master from.
func (r *Reconciler) attachedReplicasKnown(ctx context.Context, instance *rrvb2.RedisReplication, masters []string) bool {
	if r.AttachedReplicasKnown != nil {
		return r.AttachedReplicasKnown(ctx, r.K8sClient, instance, masters)
	}
	return k8sutils.GetRedisReplicationAttachedReplicasKnown(ctx, r.K8sClient, instance, masters)
}

func (r *Reconciler) configureReplicationSentinel(ctx context.Context, instance *rrvb2.RedisReplication, masterPodName string, obs *redishealer.SentinelObservation) error {
	if masterPodName == "" {
		return nil
	}
	if r.ConfigureSentinel != nil {
		return r.ConfigureSentinel(ctx, instance, masterPodName)
	}
	var unreachable []string
	if obs != nil {
		unreachable = obs.UnreachablePods
	}
	return r.configureSentinel(ctx, instance, masterPodName, unreachable)
}

func (r *Reconciler) observedRedisReplicationMaster(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, obs *redishealer.SentinelObservation) (string, error) {
	master, _, err := r.resolveObservedMaster(ctx, instance, topology, obs)
	return master, err
}

func (r *Reconciler) resolveObservedMaster(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, obs *redishealer.SentinelObservation) (string, bool, error) {
	if obs.Pending() {
		return "", false, redishealer.ErrSentinelUnconverged
	}
	if host := obs.InitializingHost(); host != "" && !standaloneRepairFollows(instance, topology) {
		master, err := r.verifyInitializingMaster(ctx, instance, topology, host)
		return master, false, err
	}
	switch len(topology.Masters) {
	case 0:
		return "", false, nil
	case 1:
		master, err := r.observedSingleMaster(ctx, instance, topology, obs)
		return master, false, err
	}
	return r.resolveMultiMaster(ctx, instance, topology, obs)
}

// standaloneRepairFollows (FORK) reports whether the links have to be repaired although some Sentinels
// were restarted and know no master yet. The others all name one address then. Waiting for the restarted
// ones would not end: the operator gives them a master only once the replication has one.
func standaloneRepairFollows(instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology) bool {
	return !instance.EnableSentinel() && topology.Complete() && len(topology.Masters) != 1
}

// namedHost returns the master address the Sentinels name: the elected one, or the one all of them name
// that know a master.
func namedHost(obs *redishealer.SentinelObservation) string {
	if obs == nil {
		return ""
	}
	if obs.ElectedHost != "" {
		return obs.ElectedHost
	}
	return obs.InitializingHost()
}

func (r *Reconciler) resolveMultiMaster(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, obs *redishealer.SentinelObservation) (string, bool, error) { //nolint:cyclop // older function, not part of this change
	quorumElected := !instance.EnableSentinel() && obs != nil && obs.ElectedHost != "" // FORK: one Sentinel may be down
	if obs != nil && obs.Incomplete && !quorumElected && !initialStandaloneBootstrap(instance, topology, obs) {
		return "", false, redishealer.ErrSentinelUnconverged
	}
	host := namedHost(obs)
	if host == "" {
		return r.redisReplicationRealMaster(ctx, instance, topology.Masters), false, nil
	}
	master, err := r.electedCandidate(ctx, instance, topology.Masters, host)
	if err == nil || !errors.Is(err, redishealer.ErrElectedMasterUnverified) {
		return master, false, err
	}
	retired, retiredErr := r.sentinelMonitorsRetiredAddress(ctx, instance, topology, obs)
	if retiredErr != nil {
		return "", false, retiredErr
	}
	if retired {
		return r.redisReplicationRealMaster(ctx, instance, topology.Masters), true, nil
	}
	if replica := r.demotedElectedMaster(ctx, instance, topology, obs); replica != "" {
		return replica, false, nil
	}
	return "", false, err
}

// demotedElectedMaster (FORK) returns the replica that a quorum of the standalone Sentinels names as
// master while none of the masters has a pod of the set attached. Sentinel records a pod only after it
// was promoted, so this one was demoted later, for example when all pods were replaced at once. Nothing
// else gets the set out of this state: Sentinel finds no other good replica, and the roles name no
// master either. When a master has replicas, the RedisSentinel controller points the Sentinels at it.
func (r *Reconciler) demotedElectedMaster(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, obs *redishealer.SentinelObservation) string {
	if instance.EnableSentinel() || !topology.Complete() || obs.ElectedHost == "" || obs.FailoverInProgress {
		return ""
	}
	replica, err := r.electedCandidate(ctx, instance, topology.Slaves, obs.ElectedHost)
	if err != nil || r.redisReplicationRealMaster(ctx, instance, topology.Masters) != "" || !r.attachedReplicasKnown(ctx, instance, topology.Masters) {
		return ""
	}
	return replica
}

func canEvaluateRetiredAddress(topology k8sutils.RedisReplicationTopology, obs *redishealer.SentinelObservation) bool {
	return topology.Complete() && obs != nil && obs.ElectedHost != "" && !obs.Pending() && !obs.Incomplete && !obs.ElectionDisputed()
}

func (r *Reconciler) sentinelMonitorsRetiredAddress(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, obs *redishealer.SentinelObservation) (bool, error) {
	if !canEvaluateRetiredAddress(topology, obs) {
		return false, nil
	}
	pods, err := redishealer.PodsOfStatefulSet(ctx, r.K8sClient, instance.Namespace, instance.RedisStatefulSet())
	if err != nil || len(pods) != int(ptr.Deref(instance.Spec.Size, 1)) {
		return false, err
	}
	for _, pod := range pods {
		if !k8sutils.IsRedisPodProbeable(&pod) || redishealer.SentinelHostMatchesPod(obs.ElectedHost, instance.Namespace, &pod) {
			return false, nil
		}
	}
	return true, nil
}

func initialStandaloneBootstrap(instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, obs *redishealer.SentinelObservation) bool {
	if instance.EnableSentinel() || obs.Monitored != 0 || len(obs.UnreachablePods) != 0 {
		return false
	}
	// FORK: the same holds after an outage of all pods, when a master was recorded before.
	return obs.NoVoterKnowsAMaster() || (instance.Status.MasterNode == "" && len(topology.Slaves) == 0)
}

func (r *Reconciler) verifyInitializingMaster(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, host string) (string, error) {
	if len(topology.Masters) != 1 {
		return "", redishealer.ErrSentinelUnconverged
	}
	if !topology.Complete() && r.redisReplicationRealMaster(ctx, instance, topology.Masters) != topology.Masters[0] {
		return "", redishealer.ErrSentinelUnconverged
	}
	return r.electedCandidate(ctx, instance, topology.Masters, host)
}

func (r *Reconciler) observedSingleMaster(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, obs *redishealer.SentinelObservation) (string, error) {
	candidate := topology.Masters[0]
	if topology.Complete() || r.redisReplicationRealMaster(ctx, instance, topology.Masters) == candidate {
		return candidate, nil
	}
	if obs == nil && instance.Status.MasterNode == candidate {
		return candidate, nil
	}
	if obs == nil || obs.ElectedHost == "" {
		return "", nil
	}
	master, err := r.electedCandidate(ctx, instance, topology.Masters, obs.ElectedHost)
	if errors.Is(err, redishealer.ErrElectedMasterUnverified) {
		return "", nil
	}
	return master, err
}

type reconciler struct {
	typ string
	rec func(ctx context.Context, instance *rrvb2.RedisReplication) (ctrl.Result, error)
}

func (r *Reconciler) reconcileFinalizer(ctx context.Context, instance *rrvb2.RedisReplication) (ctrl.Result, error) {
	if k8sutils.IsDeleted(instance) {
		if err := k8sutils.HandleRedisReplicationFinalizer(ctx, r.Client, instance, RedisReplicationFinalizer); err != nil {
			return intctrlutil.RequeueE(ctx, err, "")
		}
		return intctrlutil.Reconciled()
	}
	if err := k8sutils.AddFinalizer(ctx, instance, RedisReplicationFinalizer, r.Client); err != nil {
		return intctrlutil.RequeueE(ctx, err, "")
	}
	return intctrlutil.Reconciled()
}

func (r *Reconciler) reconcileResources(ctx context.Context, instance *rrvb2.RedisReplication) (ctrl.Result, error) {
	if err := r.holdRollout(ctx, instance); err != nil {
		return intctrlutil.RequeueE(ctx, err, "")
	}
	if err := k8sutils.CreateReplicationRedis(ctx, instance, r.K8sClient, r.Client); err != nil {
		return intctrlutil.RequeueAfter(ctx, time.Second*60, "")
	}
	if err := r.releaseRollout(ctx, instance); err != nil {
		return intctrlutil.RequeueE(ctx, err, "")
	}
	if err := k8sutils.CreateReplicationService(ctx, instance, r.K8sClient); err != nil {
		return intctrlutil.RequeueAfter(ctx, time.Second*60, "")
	}
	if err := k8sutils.ReconcileReplicationPodDisruptionBudget(ctx, instance, instance.Spec.PodDisruptionBudget, r.K8sClient); err != nil {
		return intctrlutil.RequeueAfter(ctx, time.Second*60, "")
	}
	if err := r.reconcileSentinelResources(ctx, instance); err != nil {
		return intctrlutil.RequeueE(ctx, err, "")
	}
	return intctrlutil.Reconciled()
}

func (r *Reconciler) reconcileSentinelResources(ctx context.Context, instance *rrvb2.RedisReplication) error {
	if !instance.EnableSentinel() {
		return r.reconcileSentinelPodDisruptionBudget(ctx, instance)
	}
	svc := newSentinelService(instance)
	if _, err := service.Reconcile(ctx, r.Client, svc, instance); err != nil {
		return err
	}
	// The Sentinel pods mount this ConfigMap, so it must exist before them.
	if instance.Spec.TLS != nil {
		if _, err := configmap.Reconcile(ctx, r.Client, newSentinelTLSConfigMap(instance), instance); err != nil {
			return err
		}
	}
	sts := newSentinelStatefulSet(instance, svc.Name)
	secrets := common.ReferencedSecrets(instance.Spec.TLS, nil, instance.Spec.KubernetesConfig.ExistingPasswordSecret, instance.Spec.Sentinel.ExistingPasswordSecret)
	sourceErr := secrets.StampVersions(ctx, r.K8sClient.CoreV1().Secrets(instance.Namespace), sts.Spec.Template.Annotations)
	if err := client.IgnoreNotFound(sourceErr); err != nil {
		return fmt.Errorf("failed to read embedded Sentinel secrets: %w", err)
	}
	if _, err := statefulset.Reconcile(ctx, r.Client, sts, instance, sourceErr == nil); err != nil {
		return err
	}
	return r.reconcileSentinelPodDisruptionBudget(ctx, instance)
}

func (r *Reconciler) configureSentinel(ctx context.Context, inst *rrvb2.RedisReplication, masterPodName string, unreachable []string) error {
	masterPod, err := r.K8sClient.CoreV1().Pods(inst.Namespace).Get(ctx, masterPodName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get master pod: %w", err)
	}
	master := redishealer.SentinelMasterConnection(inst.Namespace, masterPod, inst.Spec.Sentinel.ResolveHostnames)
	if master.Host == "" {
		return fmt.Errorf("master pod IP not ready")
	}

	master.Password, err = r.masterPassword(ctx, inst)
	if err != nil {
		return fmt.Errorf("get master password secret: %w", err)
	}

	return r.configureSentinelPods(ctx, inst, master, unreachable)
}

func (r *Reconciler) configureSentinelPods(ctx context.Context, inst *rrvb2.RedisReplication, master *redis.ConnectionInfo, unreachable []string) error {
	sentinelPods, err := redishealer.PodsOfStatefulSet(ctx, r.K8sClient, inst.Namespace, inst.SentinelStatefulSet())
	if err != nil {
		return fmt.Errorf("get sentinel pods: %w", err)
	}

	redisClient := r.sentinelRedisClient()
	var errs []error
	for _, pod := range sentinelPods {
		if !k8sutils.IsRedisPodProbeable(&pod) || slices.Contains(unreachable, pod.Name) {
			continue
		}
		if err := r.configureSentinelPod(ctx, redisClient, inst, pod, master); err != nil {
			errs = append(errs, fmt.Errorf("configure sentinel pod %s: %w", pod.Name, err))
		}
	}
	return errors.Join(errs...)
}

func (r *Reconciler) configureSentinelPod(
	ctx context.Context,
	redisClient redis.Client,
	inst *rrvb2.RedisReplication,
	sentinelPod corev1.Pod,
	master *redis.ConnectionInfo,
) error {
	sentinelPassword, err := r.sentinelPassword(ctx, inst)
	if err != nil {
		return err
	}
	sentinelTLS, err := r.sentinelTLSConfig(ctx, inst)
	if err != nil {
		return err
	}

	sentinelConnInfo := &redis.ConnectionInfo{
		Host:      sentinelPod.Status.PodIP,
		Port:      "26379",
		Password:  sentinelPassword,
		TLSConfig: sentinelTLS,
	}

	sentinelService := redisClient.Connect(sentinelConnInfo)

	quorum := int(inst.Spec.Sentinel.Size/2) + 1
	if err := sentinelService.SentinelMonitor(
		ctx,
		master,
		masterGroupName,
		fmt.Sprintf("%d", quorum),
	); err != nil {
		return err
	}

	if err := redis.SentinelSetChanged(ctx, sentinelService, masterGroupName, map[string]string{
		"down-after-milliseconds": inst.Spec.Sentinel.DownAfterMilliseconds,
		"parallel-syncs":          inst.Spec.Sentinel.ParallelSyncs,
		"failover-timeout":        inst.Spec.Sentinel.FailoverTimeout,
	}); err != nil {
		return err
	}

	if err := r.sentinelResetIfNeed(ctx, inst, sentinelService); err != nil {
		return err
	}

	return nil
}

func (r *Reconciler) sentinelResetIfNeed(ctx context.Context, inst *rrvb2.RedisReplication, redisService redis.Service) error {
	logger := log.FromContext(ctx)

	sentinelInfo, err := redisService.GetInfoSentinel(ctx)
	if err != nil {
		return fmt.Errorf("get sentinel info: %w", err)
	}

	masterInfo, ok := sentinelInfo.Master(masterGroupName)
	if !ok {
		return fmt.Errorf("master group %s not found in sentinel info", masterGroupName)
	}

	expectedSlaves := int(inst.Spec.GetReplicationCounts("replication")) - 1
	expectedSentinels := int(inst.Spec.Sentinel.Size)

	if !masterInfo.HasStaleEntries(expectedSlaves, expectedSentinels) {
		return nil
	}
	fields, err := redisService.SentinelMaster(ctx, masterGroupName)
	if err != nil {
		return fmt.Errorf("read sentinel master: %w", err)
	}
	if redis.SentinelFailoverInProgress(fields) {
		return nil
	}
	logger.Info("Sentinel has stale topology entries, reset needed",
		"expectedSlaves", expectedSlaves,
		"slaves", masterInfo.Slaves,
		"expectedSentinels", expectedSentinels,
		"sentinels", masterInfo.Sentinels)
	if err := redisService.SentinelReset(ctx, masterGroupName); err != nil {
		return fmt.Errorf("reset sentinel: %w", err)
	}

	return nil
}

func (r *Reconciler) reconcileRedisLinks(ctx context.Context, instance *rrvb2.RedisReplication, round *replicationRound) (ctrl.Result, error) {
	obs := round.observation
	if obs.Pending() {
		return intctrlutil.RequeueAfter(ctx, 5*time.Second, "waiting for sentinel failover or consensus")
	}
	if sts := r.unreadyStatefulSet(ctx, instance, obs); sts != "" {
		return intctrlutil.RequeueAfter(ctx, 30*time.Second, "waiting for statefulset to be ready", "statefulset", sts)
	}
	if len(instance.Spec.GetRedisDynamicConfig()) > 0 && r.IsStatefulSetReady(ctx, instance.Namespace, instance.RedisStatefulSet()) {
		if err := k8sutils.SetRedisReplicationDynamicConfig(ctx, r.K8sClient, instance); err != nil {
			return intctrlutil.RequeueE(ctx, err, "failed to set dynamic config")
		}
	}

	topology, err := r.redisReplicationTopology(ctx, instance)
	if err != nil {
		return intctrlutil.RequeueE(ctx, err, "")
	}
	return r.reconcileReplicationTopology(ctx, instance, topology, round)
}

func (r *Reconciler) unreadyStatefulSet(ctx context.Context, instance *rrvb2.RedisReplication, obs *redishealer.SentinelObservation) string {
	if !instance.EnableSentinel() {
		return ""
	}
	partialQuorum := obs != nil && obs.Incomplete && obs.ElectedHost != ""
	if !partialQuorum && !r.isSentinelStatefulSetReady(ctx, instance) {
		return instance.SentinelStatefulSet()
	}
	if name := instance.RedisStatefulSet(); !r.IsStatefulSetReady(ctx, instance.Namespace, name) {
		return name
	}
	return ""
}

func (r *Reconciler) reconcileReplicationTopology(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, round *replicationRound) (ctrl.Result, error) { //nolint:cyclop // older function, not part of this change
	repair, partial := r.needsLinkRepair(ctx, instance, topology)
	if repair {
		if err := round.recheckElection(len(topology.Masters) > 1); err != nil {
			return retryMasterObservation(ctx, err)
		}
	}
	obs := round.observation
	master, retired, err := r.resolveObservedMaster(ctx, instance, topology, obs)
	if err != nil {
		return retryMasterObservation(ctx, err)
	}
	round.retiredSentinelMaster = retired
	configure := instance.EnableSentinel()
	if repair && (obs.InitializingHost() == "" || !instance.EnableSentinel()) {
		master, configure, err = r.repairReplicationLinks(ctx, instance, topology, master, round, partial)
		if err != nil {
			log.FromContext(ctx).Error(err, "Failed to configure Redis replication", "master", master)
			if !round.demotionPending {
				return intctrlutil.RequeueAfter(ctx, replicationLinkRetry(err), "")
			}
		}
	}
	if !repair {
		r.enforceReplicaAddresses(ctx, instance, topology, master, round)
	}
	if configure {
		round.masterToMonitor = master
	}
	recordReplicationSize(instance, topology.Observed())
	return intctrlutil.Reconciled()
}

func (round *replicationRound) recheckElection(readReplicas bool) error {
	if round.observation == nil || round.recheck == nil {
		return nil
	}
	fresh, err := round.recheck(readReplicas)
	if err != nil {
		return fmt.Errorf("recheck linked Sentinel: %w", err)
	}
	if fresh == nil || (round.observation.Monitored > 0 && fresh.Monitored == 0) {
		return redishealer.ErrSentinelUnconverged
	}
	round.observation = fresh
	return nil
}

func (r *Reconciler) needsLinkRepair(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology) (repair, partial bool) {
	if !topology.Complete() {
		return false, false
	}
	if len(topology.Masters) > 1 {
		return true, false
	}
	// FORK: total master loss (every pod reports role:slave) is repaired too, see promoteReplica.
	if len(topology.Masters) == 0 && len(topology.Slaves) > 0 {
		return true, false
	}
	if len(topology.Masters) != 1 || len(topology.Slaves) == 0 {
		return false, false
	}
	countAttached := r.RedisReplicationAttachedSlaves
	if countAttached == nil {
		if r.RedisReplicationRealMaster != nil {
			return r.redisReplicationRealMaster(ctx, instance, topology.Masters) == "", false
		}
		countAttached = k8sutils.GetRedisReplicationAttachedSlaves
	}
	attached := countAttached(ctx, r.K8sClient, instance, topology.Masters[0])
	return attached >= 0 && attached < len(topology.Slaves), attached > 0
}

func (r *Reconciler) repairReplicationLinks(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, master string, round *replicationRound, partial bool) (string, bool, error) {
	if len(topology.Masters) > 1 {
		master, err := r.reconcileMultipleMasters(ctx, instance, topology, master, round)
		return master, instance.EnableSentinel(), err
	}
	if len(topology.Masters) == 0 {
		master, err := r.promoteReplica(ctx, instance, topology, round.observation)
		return master, instance.EnableSentinel(), err
	}
	configure, err := r.reconcileDisconnectedReplicas(ctx, instance, topology, master, round.observation, partial)
	return master, configure, err
}

func retryMasterObservation(ctx context.Context, err error) (ctrl.Result, error) {
	if errors.Is(err, redishealer.ErrSentinelUnconverged) || errors.Is(err, redishealer.ErrElectedMasterUnverified) {
		return intctrlutil.RequeueAfter(ctx, 5*time.Second, err.Error())
	}
	return intctrlutil.RequeueE(ctx, err, "could not verify replication master")
}

func (r *Reconciler) reconcileMultipleMasters(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, master string, round *replicationRound) (string, error) { //nolint:cyclop // older function, not part of this change
	// FORK: not gated on len(topology.Slaves) == 0 alone. A pod that reports role:slave is not
	// evidence of a live link: after a master reschedule a replica can sit on
	// replicaof <recycled-IP> with master_link_status:down, a slave in name only. Upstream's gate
	// then skips the bootstrap and, with no Sentinel election to follow, the split-brain is never
	// repaired ("current master could not be identified" every 30s, observed live). The gate is
	// widened only when every master's connected_slaves count was READ (attachedReplicasKnown): a
	// failed probe also yields master == "", and electing on it could SLAVEOF the real master into a
	// resync that discards its writes. needsLinkRepair already requires a complete topology here.
	if master == "" && (len(topology.Slaves) == 0 || r.attachedReplicasKnown(ctx, instance, topology.Masters)) {
		master = r.bootstrapReplicationMaster(ctx, instance, topology.Masters)
	}
	if master == "" {
		return "", nil
	}
	if slices.Contains(topology.Slaves, master) {
		pods := append(slices.Clone(topology.Masters), topology.Slaves...)
		return r.promote(ctx, instance, pods, master)
	}
	targets := topology.Masters
	if obs := round.observation; obs != nil && obs.ElectedHost != "" && !round.retiredSentinelMaster {
		var err error
		targets, err = untrackedMasters(topology.Masters, master, obs.TrackedReplicas)
		if err != nil {
			return master, err
		}
		round.demotionPending = len(targets) < len(topology.Masters)
	}
	if len(targets) == 1 {
		return master, nil
	}
	return master, r.createRedisReplicationLink(ctx, instance, topology.Masters, targets, master)
}

func untrackedMasters(masters []string, elected string, tracked map[string]bool) ([]string, error) {
	targets := make([]string, 0, len(masters))
	for _, name := range masters {
		known, observed := tracked[name]
		if !observed {
			return nil, fmt.Errorf("%w: no Sentinel replica observation for pod %s", redishealer.ErrSentinelUnconverged, name)
		}
		if name == elected || !known {
			targets = append(targets, name)
		}
	}
	return targets, nil
}

func (r *Reconciler) bootstrapReplicationMaster(ctx context.Context, instance *rrvb2.RedisReplication, masters []string) string {
	if recorded := instance.Status.MasterNode; recorded != "" && slices.Contains(masters, recorded) && k8sutils.IsPodRunning(ctx, r.K8sClient, instance.Namespace, recorded) {
		log.FromContext(ctx).Info("Bootstrapping replication from the recorded master", "master", recorded)
		return recorded
	}
	if best := k8sutils.GetRedisReplicationBestMaster(ctx, r.K8sClient, instance, masters); best != "" {
		log.FromContext(ctx).Info("Bootstrapping replication from the best replication offset", "master", best)
		return best
	}
	log.FromContext(ctx).Info("Bootstrapping replication from the first standalone master", "master", masters[0])
	return masters[0]
}

// promoteReplica handles TOTAL MASTER LOSS (FORK, not upstream as of 7dd3f3dc): every pod of a
// complete topology reports role:slave. Typically the previous master pod was deleted and its Pod
// IP recycled, leaving every replica pointed at an address that is no longer their master.
// Upstream only clears status.masterNode for this state and waits for Sentinel, but a Sentinel
// that still sees the stale address answering never fails over, so the set stays master-less.
//
// The elected pod is, in order: the replica Sentinel currently names as master (so the operator
// never fights a failover Sentinel has already decided), else the last recorded master if it is
// still one of the observed replicas and running, else the replica with the highest replication
// offset, else the first replica. See promote for an elected pod that holds no keys.
func (r *Reconciler) promoteReplica(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, obs *redishealer.SentinelObservation) (string, error) {
	replicas := topology.Slaves
	elected := ""
	if host := namedHost(obs); host != "" {
		if name, err := r.electedCandidate(ctx, instance, replicas, host); err == nil {
			elected = name
		} else if !errors.Is(err, redishealer.ErrElectedMasterUnverified) {
			return "", err
		}
	}
	if elected == "" {
		if recorded := instance.Status.MasterNode; recorded != "" && slices.Contains(replicas, recorded) && k8sutils.IsPodRunning(ctx, r.K8sClient, instance.Namespace, recorded) {
			elected = recorded
		} else if best := k8sutils.GetRedisReplicationBestMaster(ctx, r.K8sClient, instance, replicas); best != "" {
			elected = best
		} else {
			elected = replicas[0]
		}
	}
	log.FromContext(ctx).Info("No master found among replication pods; promoting a replica to master",
		"electedMaster", elected, "replicas", replicas)
	return r.promote(ctx, instance, replicas, elected)
}

// promote (FORK) makes a replica the master of all pods. createRedisReplicationLink refuses a master that
// holds no keys while another pod does. A replica gets no writes, so waiting would not change that: a pod
// that holds data is promoted instead.
func (r *Reconciler) promote(ctx context.Context, instance *rrvb2.RedisReplication, pods []string, elected string) (string, error) {
	err := r.createRedisReplicationLink(ctx, instance, pods, pods, elected)
	var empty *emptyMasterError
	if !errors.As(err, &empty) || len(empty.holdingData) == 0 || len(empty.unknown) > 0 {
		return elected, err
	}
	holder := r.bootstrapReplicationMaster(ctx, instance, empty.holdingData)
	log.FromContext(ctx).Info("The elected pod holds no keys, using one that holds data", "elected", elected, "master", holder)
	return holder, r.createRedisReplicationLink(ctx, instance, pods, pods, holder)
}

func (r *Reconciler) reconcileDisconnectedReplicas(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, master string, obs *redishealer.SentinelObservation, _ bool) (bool, error) {
	if obs != nil && obs.Incomplete && !partialViewAllows(instance, obs) {
		return false, redishealer.ErrSentinelUnconverged
	}
	if instance.EnableSentinel() {
		return r.recoverOrphanedReplicas(ctx, instance, topology, master, obs)
	}
	if err := r.verifyStandaloneSentinelMaster(ctx, instance, topology, obs); err != nil {
		return false, err
	}
	// FORK: re-point EVERY replica at the master, not only the ones upstream's partial recovery
	// targets (link down AND an upstream address outside this set). A replica attached with its
	// link UP to a foreign namespace's master (a recycled Pod IP on this flat no-auth CNI), or
	// stuck on replicaof <self>, is invisible to that filter but is not counted in the master's
	// connected_slaves, which is what brought us here. CreateMasterSlaveReplication skips the
	// SLAVEOF for a replica already attached to the master's address, so the healthy ones are
	// not touched.
	pods := append(topology.Masters, topology.Slaves...)
	return false, r.createRedisReplicationLink(ctx, instance, pods, pods, master)
}

// partialViewAllows (FORK) reports whether replicas may be linked to the only master although not every
// standalone Sentinel answered: a quorum elected a master, which is compared with that one afterwards,
// or none of those that answered names a pod.
func partialViewAllows(instance *rrvb2.RedisReplication, obs *redishealer.SentinelObservation) bool {
	return !instance.EnableSentinel() && !obs.FailoverInProgress && (obs.ElectedHost != "" || obs.Monitored == 0)
}

// enforceReplicaAddresses (FORK) keeps every replica on the address of the only master, also when all of
// them are attached to it. After a failover Sentinel leaves them on a Pod IP, which is lost when the
// master pod is replaced. Sentinel must agree with the master. A failure is logged and tried again with
// the next reconcile: the replicas work, so status and labels must not wait for it.
func (r *Reconciler) enforceReplicaAddresses(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, master string, round *replicationRound) {
	if !topology.Complete() || len(topology.Masters) != 1 || master != topology.Masters[0] || len(topology.Slaves) == 0 {
		return
	}
	logger := log.FromContext(ctx).WithValues("master", master)
	drifted, err := r.driftedReplicas(ctx, instance, master, topology.Slaves)
	if err != nil {
		logger.Error(err, "Could not compare the master address of the replicas")
		return
	}
	if len(drifted) == 0 {
		return
	}
	if err := round.recheckElection(false); err != nil {
		logger.Info("Replicas have another master address, waiting for Sentinel to settle", "replicas", drifted, "reason", err.Error())
		return
	}
	if err := r.verifyEnforcedMaster(ctx, instance, topology, master, round.observation); err != nil {
		logger.Info("Replicas have another master address, but Sentinel does not confirm the master", "replicas", drifted, "reason", err.Error())
		return
	}
	logger.Info("Linking replicas that have another master address", "replicas", drifted)
	targets := append([]string{master}, drifted...)
	if err := r.createRedisReplicationLink(ctx, instance, append([]string{master}, topology.Slaves...), targets, master); err != nil {
		logger.Error(err, "Failed to enforce the master address of the replicas", "replicas", drifted)
	}
}

func (r *Reconciler) driftedReplicas(ctx context.Context, instance *rrvb2.RedisReplication, master string, replicas []string) ([]string, error) {
	linkByHostname, err := r.linkReplicationByHostname(ctx, instance)
	if err != nil {
		return nil, err
	}
	if r.DriftedReplicas != nil {
		return r.DriftedReplicas(ctx, r.K8sClient, instance, master, replicas, linkByHostname)
	}
	return k8sutils.GetRedisReplicationDriftedReplicas(ctx, r.K8sClient, instance, master, replicas, linkByHostname)
}

func (r *Reconciler) verifyEnforcedMaster(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, master string, obs *redishealer.SentinelObservation) error {
	if obs.Pending() || (obs != nil && obs.Incomplete && !partialViewAllows(instance, obs)) {
		return redishealer.ErrSentinelUnconverged
	}
	if !instance.EnableSentinel() {
		return r.verifyStandaloneSentinelMaster(ctx, instance, topology, obs)
	}
	pod, err := r.K8sClient.CoreV1().Pods(instance.Namespace).Get(ctx, master, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if sentinelRecoveryStateFor(instance, pod, obs) != sentinelConfirmed || !redishealer.SentinelHostMatchesPod(obs.ElectedHost, instance.Namespace, pod) {
		return redishealer.ErrSentinelUnconverged
	}
	return nil
}

func (r *Reconciler) verifyStandaloneSentinelMaster(ctx context.Context, instance *rrvb2.RedisReplication, topology k8sutils.RedisReplicationTopology, obs *redishealer.SentinelObservation) error {
	host := namedHost(obs)
	if host == "" {
		return nil
	}
	if obs.ElectionDisputed() {
		return redishealer.ErrSentinelUnconverged
	}
	_, err := r.electedCandidate(ctx, instance, topology.Masters, host)
	if err == nil || !errors.Is(err, redishealer.ErrElectedMasterUnverified) {
		return err
	}
	retired, retiredErr := r.sentinelMonitorsRetiredAddress(ctx, instance, topology, obs)
	if retiredErr != nil {
		return retiredErr
	}
	if retired {
		return nil
	}
	return err
}

func recordReplicationSize(instance *rrvb2.RedisReplication, observed int) {
	mismatch := 0.0
	if int(*instance.Spec.Size) != observed {
		mismatch = 1
	}
	monitoring.RedisReplicationReplicasSizeMismatch.WithLabelValues(instance.Namespace, instance.Name).Set(mismatch)
	monitoring.RedisReplicationReplicasSizeCurrent.WithLabelValues(instance.Namespace, instance.Name).Set(float64(observed))
	monitoring.RedisReplicationReplicasSizeDesired.WithLabelValues(instance.Namespace, instance.Name).Set(float64(*instance.Spec.Size))
}

// reconcileStatus update status and label.
func (r *Reconciler) reconcileStatus(ctx context.Context, instance *rrvb2.RedisReplication, obs *redishealer.SentinelObservation) (ctrl.Result, error) {
	topology, err := r.redisReplicationTopology(ctx, instance)
	if err != nil {
		return intctrlutil.RequeueE(ctx, err, "")
	}
	realMaster, err := r.observedRedisReplicationMaster(ctx, instance, topology, obs)
	if err != nil {
		return retryMasterObservation(ctx, err)
	}
	// Every pod answered and none is a master: there is no master to record, as
	// opposed to a master that could not be identified.
	masterAbsent := topology.Complete() && len(topology.Masters) == 0
	if err = r.UpdateRedisReplicationMaster(ctx, instance, realMaster, masterAbsent); err != nil {
		return intctrlutil.RequeueE(ctx, err, "")
	}
	labels := common.GetRedisLabels(instance.GetName(), common.SetupTypeReplication, "replication", instance.GetLabels())
	if err = r.Healer.UpdateRedisRoleLabel(ctx, instance.GetNamespace(), labels, instance.Spec.KubernetesConfig.ExistingPasswordSecret, instance.Spec.TLS, realMaster); err != nil {
		return intctrlutil.RequeueE(ctx, err, "")
	}

	if realMaster != "" {
		monitoring.RedisReplicationConnectedSlavesTotal.WithLabelValues(instance.Namespace, instance.Name).Set(float64(len(topology.Slaves)))
	} else {
		monitoring.RedisReplicationConnectedSlavesTotal.WithLabelValues(instance.Namespace, instance.Name).Set(float64(0))
	}

	return intctrlutil.Reconciled()
}

func (r *Reconciler) updateStatus(ctx context.Context, rr *rrvb2.RedisReplication, status rrvb2.RedisReplicationStatus) error {
	copy := rr.DeepCopy()
	copy.Spec = rrvb2.RedisReplicationSpec{}
	copy.Status = status
	return common.UpdateStatus(ctx, r.Client, copy)
}

func configSourceKeys(instance *rrvb2.RedisReplication) []string {
	secrets := common.ReferencedSecrets(instance.Spec.TLS, instance.Spec.ACL, instance.Spec.KubernetesConfig.ExistingPasswordSecret, embeddedSentinelPassword(instance))
	return common.ConfigSourceKeys(secrets, common.AdditionalConfigMap(instance.Spec.RedisConfig))
}

// SetupWithManager sets up the controller with the Manager.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, opts controller.Options) error {
	b := ctrl.NewControllerManagedBy(mgr).
		For(&rrvb2.RedisReplication{}).
		Owns(&appsv1.StatefulSet{}, builder.WithPredicates(readyPodsChanged)).
		WithOptions(opts)
	if err := common.WatchConfigSources(mgr, b, &rrvb2.RedisReplication{}, &rrvb2.RedisReplicationList{}, configSourceKeys); err != nil {
		return err
	}
	return b.Complete(r)
}
