package redis

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	redisSetupTypeLabel = "redis_setup_type"
	// goneReplicaGrace is how long a replica without a pod must be down before a Sentinel forgets it.
	goneReplicaGrace = 60 * time.Second
	// forgetAgainAfter keeps a Sentinel that lists the same entry again from being reset on every pass.
	forgetAgainAfter = time.Hour
	// helloWait is some times the 2 s after which a running Sentinel says hello again.
	helloWait = 10 * time.Second
	// peerKeyPrefix keeps the record of a Sentinel address apart from that of a replica with the same one.
	peerKeyPrefix = "peer/"
	// twiceKeyPrefix does the same for a pod of the set, whose other records are dropped on every pass.
	twiceKeyPrefix = "twice/"
)

// ReplicaReport holds the replicas that the Sentinels list and that are no pod of the set.
type ReplicaReport struct {
	// Unexpected are the running caches of another set that cannot be removed now, or that the resets did not
	// remove. It is nil when that was not checked, and empty when it was and there is none.
	Unexpected []string
	// Unmanaged are the others that answer. Nothing is reset for them. It is nil when the entries were not checked.
	Unmanaged []UnmanagedReplica
}

// UnmanagedReplica answers, but is neither a pod of the set nor known as a cache of another one.
type UnmanagedReplica struct {
	Host string
	// MayLead is set when a Sentinel sees it as a master, or could promote it.
	MayLead bool
	// Unsure is set when the operator may not look whether it is a cache of another set.
	Unsure bool
}

// owner is what the operator knows about a replica that is no pod of the set.
type owner int

const (
	ownerNone    owner = iota // no managed cache has the address
	ownerOther                // a cache of another set has it
	ownerUnknown              // the pods of all namespaces may not be listed
)

type sentinelView struct {
	service  redis.Service
	pod      string
	master   string // the name of the master pod
	replicas []redis.SentinelReplicaState
	oldPeers []string // the hosts of other Sentinels that it lists and that are gone, see otherPeers
	talking  []string // the same for those that still say hello
}

// SentinelForgetGoneReplicas (FORK) removes entries that no longer belong to the set. Sentinel never
// drops a replica by itself; only SENTINEL RESET does, and it also drops the good entries for some
// seconds. So nothing is reset unless every Sentinel agrees on a healthy master, runs no failover and
// tracks every pod of the set. Anything unreadable means: change nothing.
//
// An address that is down, such as the one of a replaced pod, is forgotten by one Sentinel per call; the
// next call checks again, which is the check between two Sentinels. An address that now belongs to a
// running cache of another set needs all Sentinels at once, see forgetForeign.
//
// The same goes for the address of a Sentinel that is gone: it still counts for the majority that a failover
// needs. While a pod of either set is missing, such an address stays.
//
// A pod of the set that a Sentinel lists twice is handled like an address that is down. When such a pod is
// promoted, Sentinel marks only one of the entries and tells the other one, so the same pod, to replicate
// from itself.
//
// It returns the entries that answer and do not belong to the set, see ReplicaReport. The second result asks for
// the next call soon: a cache of another set is connected now, and only the time after its own operator took it
// back is of use, or a reset failed, or another Sentinel still lists a pod twice.
func (h *healer) SentinelForgetGoneReplicas(ctx context.Context, rs *rsvb2.RedisSentinel, rr *rrvb2.RedisReplication) (ReplicaReport, bool, error) {
	logger := log.FromContext(ctx)
	h.restoreInfoPeriod(ctx, rs)
	pods, err := PodsOfStatefulSet(ctx, h.k8s, rr.Namespace, rr.RedisStatefulSet())
	if err != nil {
		return ReplicaReport{}, false, fmt.Errorf("pods of %s: %w", rr.RedisStatefulSet(), err)
	}
	h.dropRecords(rs, func(host string) bool { return podWithHost(pods, host) != nil })
	if !allReady(pods, int(rr.Spec.GetReplicationCounts("replication"))) {
		logger.Info("Not checking the entries of the Sentinels: a pod of the set is missing or not ready", "statefulset", rr.RedisStatefulSet())
		return ReplicaReport{}, h.mustRepeat(rs), nil
	}
	views, unsettled, err := h.settledSentinels(ctx, rs, pods)
	if err != nil {
		return ReplicaReport{}, h.mustRepeat(rs), err
	}
	if unsettled != "" {
		logger.Info("Not checking the entries of the Sentinels: they are not settled", "reason", unsettled)
		return ReplicaReport{}, h.mustRepeat(rs), nil
	}

	h.dropListedOnce(rs, pods, views)
	stale, err := h.staleEntries(ctx, pods, views)
	if err != nil {
		return ReplicaReport{}, h.mustRepeat(rs), err
	}
	report := ReplicaReport{Unmanaged: stale.unmanaged}
	if err := h.dropAttached(ctx, rr, pods, views[0].master, &stale); err != nil {
		// nil when none is held: not checked.
		report.Unexpected, report.Unmanaged = append([]string(nil), stale.held...), nil
		return report, h.mustRepeat(rs), err
	}
	gaveUp, reset, err := h.forgetForeign(ctx, rs, pods, stale.foreign)
	report.Unexpected = append(stale.held, gaveUp...)
	if err != nil || reset {
		report.Unmanaged = nil
		return report, err != nil, err
	}
	soon := slices.ContainsFunc(stale.held, func(host string) bool { return h.huntForeign(rs, host) })
	twiceLeft, err := h.forgetDown(ctx, rs, rr, pods, stale)
	return report, soon || twiceLeft, err
}

// forgetDown resets at most one Sentinel that lists an address that is down, or a pod twice. The second comes first:
// until every Sentinel is rid of it, a promoted pod can be told to follow itself. So it returns true when the
// replicas are back after the reset and another Sentinel still lists a pod twice.
func (h *healer) forgetDown(ctx context.Context, rs *rsvb2.RedisSentinel, rr *rrvb2.RedisReplication, pods []corev1.Pod, stale staleSet) (twiceLeft bool, err error) {
	slices.SortStableFunc(stale.down, func(a, b staleEntry) int { return a.rank() - b.rank() })
	for _, entry := range stale.down {
		if slices.Contains(stale.held, entry.host) || !h.mayForget(rs, entry) {
			continue
		}
		log.FromContext(ctx).Info("WARNING: resetting a Sentinel that lists an entry that no longer belongs to this set", "sentinel", entry.view.pod, "entry", entry.host, "isSentinel", entry.peer, "listedTwice", entry.twice)
		learned, err := h.resetOne(ctx, rs, rr, pods, entry.view)
		if err != nil {
			h.forgotten.Delete(forgetKey(rs, entry))
			return false, err
		}
		return learned && h.twiceElsewhere(rs, stale.down, entry.view.pod), nil
	}
	return false, nil
}

// twiceElsewhere reports whether a Sentinel other than the named one lists a pod twice and was not reset for it yet.
func (h *healer) twiceElsewhere(rs *rsvb2.RedisSentinel, entries []staleEntry, sentinel string) bool {
	return slices.ContainsFunc(entries, func(entry staleEntry) bool {
		_, recent := h.forgotten.Load(forgetKey(rs, entry))
		return entry.twice && entry.view.pod != sentinel && !recent
	})
}

// resetOne resets one Sentinel, which then learns the replicas again within about a second. It returns false when
// they were not back in time.
func (h *healer) resetOne(ctx context.Context, rs *rsvb2.RedisSentinel, rr *rrvb2.RedisReplication, pods []corev1.Pod, view sentinelView) (learned bool, err error) {
	group := rs.Spec.RedisSentinelConfig.MasterGroupName
	defer h.restoreInfoPeriod(ctx, rs)
	short, err := h.shortenInfoPeriod(ctx, rs, []sentinelView{view})
	if err != nil {
		return false, err
	}
	if err := resetInTime(ctx, view.service, group); err != nil {
		return false, err
	}
	if !h.awaitReplicas(ctx, group, pods, short) {
		h.failoverAfterReset(ctx, rs, rr, pods)
		return false, nil
	}
	return true, nil
}

type staleEntry struct {
	view  sentinelView
	host  string // the name of the pod when twice is set
	peer  bool   // another Sentinel, not a replica
	twice bool   // a pod of the set with more than one entry
}

func (e staleEntry) rank() int {
	if e.twice {
		return 0
	}
	return 1
}

type staleSet struct {
	down    []staleEntry // for at least goneReplicaGrace, and pods of the set that are listed twice
	foreign []staleEntry // running caches of another set, on every Sentinel that lists them
	// held are the hosts of running caches of another set that must wait: they are connected to the master
	// of this set, which would report them again after a reset, or a replica of this set is not.
	held []string
	// unmanaged are only reported. They are in no other list, so that nothing is reset for them.
	unmanaged []UnmanagedReplica
}

func (h *healer) staleEntries(ctx context.Context, pods []corev1.Pod, views []sentinelView) (staleSet, error) {
	stale := staleSet{held: []string{}, unmanaged: []UnmanagedReplica{}}
	foreign, err := h.foreignHosts(ctx, pods, views)
	if err != nil {
		return staleSet{}, err
	}
	var talking []string
	for _, view := range views {
		talking = append(talking, view.talking...)
		for _, replica := range view.replicas {
			if podWithHost(pods, replica.Host) != nil {
				continue
			}
			stale.add(staleEntry{view: view, host: replica.Host}, replica, foreign[replica.Host], pods)
		}
		for _, pod := range listedTwice(pods, view.replicas) {
			stale.down = append(stale.down, staleEntry{view: view, host: pod, twice: true})
		}
		for _, host := range view.oldPeers {
			stale.down = append(stale.down, staleEntry{view: view, host: host, peer: true})
		}
	}
	if len(talking) > 0 {
		slices.Sort(talking)
		log.FromContext(ctx).Info("WARNING: Sentinels that are not of this set still say hello to it", "entries", slices.Compact(talking))
	}
	return stale, nil
}

// listedTwice returns the names of the pods that have more than one entry.
func listedTwice(pods []corev1.Pod, replicas []redis.SentinelReplicaState) (names []string) {
	entries := map[string]int{}
	for _, replica := range replicas {
		if pod := podWithHost(pods, replica.Host); pod != nil {
			entries[pod.Name]++
			if entries[pod.Name] == 2 {
				names = append(names, pod.Name)
			}
		}
	}
	return names
}

// dropListedOnce drops the record of a pod that was listed twice once its Sentinel has one entry for it: only
// another failover can add a second one, and that is a new one.
func (h *healer) dropListedOnce(rs *rsvb2.RedisSentinel, pods []corev1.Pod, views []sentinelView) {
	for _, view := range views {
		twice := listedTwice(pods, view.replicas)
		own := rs.Namespace + "/" + view.pod + "/" + twiceKeyPrefix
		dropKeys(&h.forgotten, func(key string) bool {
			pod, found := strings.CutPrefix(key, own)
			return found && !slices.Contains(twice, pod)
		})
	}
}

// foreignHosts tells for every running replica that is no pod of the set who has it.
func (h *healer) foreignHosts(ctx context.Context, pods []corev1.Pod, views []sentinelView) (map[string]owner, error) {
	foreign := map[string]owner{}
	// What one Sentinel sees running counts for all: another one may not see yet that it came up.
	for _, view := range views {
		for _, replica := range view.replicas {
			if _, known := foreign[replica.Host]; known || replica.Down || podWithHost(pods, replica.Host) != nil {
				continue
			}
			found, err := h.managedElsewhere(ctx, replica.Host)
			if err != nil {
				return nil, err
			}
			foreign[replica.Host] = found
		}
	}
	return foreign, nil
}

func (s *staleSet) add(entry staleEntry, replica redis.SentinelReplicaState, has owner, pods []corev1.Pod) {
	switch {
	case has != ownerOther:
		if !replica.Down {
			s.addUnmanaged(UnmanagedReplica{Host: entry.host, MayLead: !replica.NeverMaster, Unsure: has == ownerOther})
		} else if replica.DownFor >= goneReplicaGrace {
			s.down = append(s.down, entry)
		}
	case !replica.Down && replica.MasterHost != "" && podWithHost(pods, replica.MasterHost) != nil:
		s.hold(entry.host)
	default:
		s.foreign = append(s.foreign, entry)
	}
}

// addUnmanaged keeps one entry for each host. When the Sentinels do not see the same, the worse counts.
func (s *staleSet) addUnmanaged(replica UnmanagedReplica) {
	at := slices.IndexFunc(s.unmanaged, func(known UnmanagedReplica) bool { return known.Host == replica.Host })
	if at < 0 {
		s.unmanaged = append(s.unmanaged, replica)
		return
	}
	s.unmanaged[at].MayLead = s.unmanaged[at].MayLead && replica.MayLead
}

func (s *staleSet) hold(host string) {
	if !slices.Contains(s.held, host) {
		s.held = append(s.held, host)
	}
}

// holdForeign takes the hosts that match, and those already held, out of the next round.
func (s *staleSet) holdForeign(match func(host string) bool) {
	for _, entry := range s.foreign {
		if match(entry.host) {
			s.hold(entry.host)
		}
	}
	s.foreign = slices.DeleteFunc(s.foreign, func(entry staleEntry) bool { return slices.Contains(s.held, entry.host) })
}

func forgetKey(rs *rsvb2.RedisSentinel, entry staleEntry) string {
	host := entry.host
	switch {
	case entry.peer:
		host = peerKeyPrefix + host
	case entry.twice:
		host = twiceKeyPrefix + host
	}
	return rs.Namespace + "/" + entry.view.pod + "/" + host
}

// mayForget records the reset and refuses the same entry on the same Sentinel for forgetAgainAfter.
func (h *healer) mayForget(rs *rsvb2.RedisSentinel, entry staleEntry) bool {
	now := h.clock()
	h.forgotten.Range(func(key, at any) bool {
		if now.Sub(at.(time.Time)) >= forgetAgainAfter {
			h.forgotten.Delete(key)
		}
		return true
	})
	_, recent := h.forgotten.LoadOrStore(forgetKey(rs, entry), now)
	return !recent
}

// dropRecords drops all records of a host: a pod of the set has it again, so the entry that this pod leaves
// behind later is a new one.
func (h *healer) dropRecords(rs *rsvb2.RedisSentinel, drop func(host string) bool) {
	own := foreignKey(rs, "")
	dropKeys(&h.foreign, func(key string) bool { return strings.HasPrefix(key, own) && drop(strings.TrimPrefix(key, own)) })
	h.dropForgotten(rs, drop)
}

func (h *healer) dropForgotten(rs *rsvb2.RedisSentinel, drop func(host string) bool) {
	own := rs.Namespace + "/" + rs.GetStatefulSetName() + "-"
	dropKeys(&h.forgotten, func(key string) bool {
		rest, found := strings.CutPrefix(key, own)
		ordinal, host, _ := strings.Cut(rest, "/")
		// A set with a longer name can begin like this one, but only its own pods have a number here.
		_, err := strconv.Atoi(ordinal)
		return found && err == nil && drop(host)
	})
}

func dropKeys(records *sync.Map, drop func(key string) bool) {
	records.Range(func(key, _ any) bool {
		if drop(key.(string)) {
			records.Delete(key)
		}
		return true
	})
}

// settledSentinels reads every Sentinel. It returns a reason unless all of them run, name the same
// master pod, flag it as nothing but "master", know each other and track all other pods of the set.
func (h *healer) settledSentinels(ctx context.Context, rs *rsvb2.RedisSentinel, pods []corev1.Pod) ([]sentinelView, string, error) {
	group, want := rs.Spec.RedisSentinelConfig.MasterGroupName, int(rs.Spec.GetSentinelCounts("sentinel"))
	sentinels, err := PodsOfStatefulSet(ctx, h.k8s, rs.Namespace, rs.GetStatefulSetName())
	if err != nil {
		return nil, "", fmt.Errorf("pods of %s: %w", rs.GetStatefulSetName(), err)
	}
	h.dropLivePeers(rs, sentinels)
	if !allReady(sentinels, want) {
		return nil, "a Sentinel pod is missing or not ready", nil
	}
	unsettled, masterPod := "", ""
	var views []sentinelView
	err = forEachSentinelPod(ctx, h.k8s, h.redis, rs, func(pod *corev1.Pod, sentinel redis.Service) error {
		fields, err := sentinel.SentinelMaster(ctx, group)
		if err != nil {
			return err
		}
		master := healthyMaster(fields, pods, masterPod)
		if master == nil {
			unsettled = "the Sentinels do not agree on a healthy master"
			return nil
		}
		masterPod = master.Name
		view := sentinelView{service: sentinel, pod: pod.Name, master: master.Name}
		reason, err := view.read(ctx, group, sentinels, pods)
		if err != nil {
			return err
		}
		if reason != "" {
			unsettled = reason
		}
		views = append(views, view)
		return nil
	})
	if err == nil && unsettled == "" && len(views) != want {
		unsettled = "a Sentinel was not read"
	}
	return views, unsettled, err
}

// healthyMaster returns the pod that the Sentinel names as master, or nil when it is no pod of the set, has
// any other flag, or is not the one that another Sentinel named.
func healthyMaster(fields map[string]string, pods []corev1.Pod, named string) *corev1.Pod {
	master := podWithHost(pods, addressHost(fields["ip"]))
	if master == nil || fields["flags"] != "master" || (named != "" && named != master.Name) {
		return nil
	}
	return master
}

// read fills in what the Sentinel knows besides its master. It returns a reason unless that is every other
// Sentinel and every other pod of the set.
func (view *sentinelView) read(ctx context.Context, group string, sentinels, pods []corev1.Pod) (string, error) {
	reason := ""
	peers, err := view.service.SentinelPeerStates(ctx, group)
	if err != nil {
		return "", err
	}
	if !tracksOthers(peers, sentinels, view.pod) {
		reason = "a Sentinel does not know every other Sentinel"
	}
	view.replicas, err = view.service.SentinelReplicaStates(ctx, group)
	if err != nil {
		return "", err
	}
	if !tracksOthers(view.replicas, pods, view.master) {
		reason = "a Sentinel does not track every pod of the set"
	}
	view.oldPeers, view.talking = otherPeers(sentinels, peers)
	return reason, nil
}

// tracksOthers reports whether the list has every pod except the one named self.
func tracksOthers(states []redis.SentinelReplicaState, pods []corev1.Pod, self string) bool {
	for i := range pods {
		if pods[i].Name != self && !tracksPod(states, &pods[i]) {
			return false
		}
	}
	return true
}

// dropLivePeers drops the records of old Sentinels whose address is one of a Sentinel of the set now.
func (h *healer) dropLivePeers(rs *rsvb2.RedisSentinel, sentinels []corev1.Pod) {
	h.dropForgotten(rs, func(host string) bool {
		peer, isPeer := strings.CutPrefix(host, peerKeyPrefix)
		return isPeer && podWithHost(sentinels, peer) != nil
	})
}

// otherPeers returns the other Sentinels that are no pod of the set: those that sent no hello for
// goneReplicaGrace, and those that sent one just now. Down is not enough for the first: a Sentinel of another
// set that has the address now answers, but it never votes here. A reset does not help against the second,
// which would be listed again, so they are only reported.
func otherPeers(sentinels []corev1.Pod, peers []redis.SentinelReplicaState) (old, talking []string) {
	for _, peer := range peers {
		switch {
		case peer.Silent < 0 || podWithHost(sentinels, peer.Host) != nil:
		case peer.Silent >= goneReplicaGrace:
			old = append(old, peer.Host)
		case peer.Silent < helloWait:
			talking = append(talking, peer.Host)
		}
	}
	return old, talking
}

// managedElsewhere tells whether a Redis pod outside the set has the address. Other replicas that
// answer, such as a reader that is not managed here, are left alone. An operator that may not list
// pods in all namespaces cannot tell, so it leaves the entry too.
func (h *healer) managedElsewhere(ctx context.Context, host string) (owner, error) {
	// status.podIP selects by the first address only. When it finds no pod, host can be the second one.
	for _, options := range []metav1.ListOptions{
		{FieldSelector: fields.OneTermEqualSelector("status.podIP", host).String()},
		{LabelSelector: redisSetupTypeLabel},
	} {
		pods, err := h.k8s.CoreV1().Pods(metav1.NamespaceAll).List(ctx, options)
		if apierrors.IsForbidden(err) {
			log.FromContext(ctx).Info("Cannot tell whether a tracked replica belongs to another set: the pods of all namespaces may not be listed", "entry", host)
			return ownerUnknown, nil
		}
		if err != nil {
			return ownerNone, fmt.Errorf("look up the pod of a tracked replica: %w", err)
		}
		found := false
		for i := range pods.Items {
			pod := &pods.Items[i]
			if !isSentinelReachable(pod) || podWithHost([]corev1.Pod{*pod}, host) == nil {
				continue
			}
			found = true
			if !pod.Spec.HostNetwork && pod.Labels[redisSetupTypeLabel] != "" {
				return ownerOther, nil
			}
		}
		if found {
			return ownerNone, nil
		}
	}
	return ownerNone, nil
}

func allReady(pods []corev1.Pod, want int) bool {
	return len(pods) == want && !slices.ContainsFunc(pods, func(pod corev1.Pod) bool {
		return !isSentinelReachable(&pod) || !slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
		})
	})
}

func podWithHost(pods []corev1.Pod, host string) *corev1.Pod {
	for i := range pods {
		if slices.ContainsFunc(podAliases(pods[i].Namespace, &pods[i]), func(alias string) bool { return addressHost(alias) == host }) {
			return &pods[i]
		}
	}
	return nil
}

func tracksPod(replicas []redis.SentinelReplicaState, pod *corev1.Pod) bool {
	return slices.ContainsFunc(replicas, func(replica redis.SentinelReplicaState) bool {
		return !replica.Down && podWithHost([]corev1.Pod{*pod}, replica.Host) != nil
	})
}
