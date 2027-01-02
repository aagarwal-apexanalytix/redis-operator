package redis

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/k8sutils"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	// lookLimit is the time for one look at a whole set. A pod on a lost node must not hold up other sets.
	lookLimit = 2 * time.Second
	// failoverPause is how long nothing else is done to a set after a failover was asked for: only the
	// Sentinel that leads knows about it, another one would start a second one.
	failoverPause = 10 * time.Second
	// failoverTries is how often a failover is started for one loss.
	failoverTries = 3
	// While the master is not read: a look every quickLook during quickLooks, then every slowLook until slowLooks.
	quickLook, quickLooks = 2 * time.Second, time.Minute
	slowLook, slowLooks   = 10 * time.Second, 10 * time.Minute
)

// PodState is what one pod of the set says about its data.
type PodState struct {
	Pod corev1.Pod
	redis.DataState
	// Read is false when the pod does not answer or its keys do not count.
	Read bool
	// Refused is set when it refuses the login: it runs, and can hold data that the operator cannot read.
	Refused bool
	// Untrusted is set when its certificate and the CA of the Secret do not fit: it runs, and can hold data too.
	Untrusted bool
	// OfEmptySet is set when it continues a set that held no keys: nothing is lost with a pod that cannot be read.
	OfEmptySet bool
}

// readSet asks all pods at once. The keys of a replica that may hold the data of another set do not count.
func (r *masterRecords) readSet(ctx context.Context, k8s kubernetes.Interface, client redis.Client, rr *rrvb2.RedisReplication, pods []corev1.Pod) ([]PodState, error) {
	ctx, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	password, err := GetPassword(ctx, k8s, rr.Namespace, rr.Spec.KubernetesConfig.ExistingPasswordSecret)
	if err != nil {
		return nil, err
	}
	missing := missingPods(rr, pods)
	// A replica can still follow the name of a pod that does not exist at the moment.
	members := k8sutils.RedisReplicationMembersOf(rr, slices.Concat(pods, missing))
	states := make([]PodState, len(pods))
	asks := make([]func(context.Context) (redis.DataState, error), len(pods))
	for i, pod := range pods {
		states[i].Pod = pod
		if !k8sutils.IsRedisPodProbeable(&pod) {
			continue
		}
		conn, err := createConnectionInfo(ctx, pod, password, rr.Spec.TLS, k8s, rr.Namespace, "6379")
		if err != nil {
			return nil, err
		}
		asks[i] = client.Connect(conn).DataState
	}
	for i, answer := range askAll(ctx, asks) {
		if asks[i] == nil {
			continue
		}
		if answer.err != nil {
			log.FromContext(ctx).Info("Could not read the data state of a pod", "pod", states[i].Pod.Name, "error", answer.err.Error())
			states[i].Refused, states[i].Untrusted = refusesLogin(answer.err), failsTrust(answer.err)
			continue
		}
		states[i].DataState = answer.value
		states[i].Read = !answer.value.Busy
	}
	return r.judge(rr, states, members, missing), nil
}

// judge decides which answers count for the set.
func (r *masterRecords) judge(rr *rrvb2.RedisReplication, states []PodState, members k8sutils.RedisReplicationMembers, missing []corev1.Pod) []PodState {
	known, empty := r.history(rr, states)
	for i := range states {
		states[i].Read = states[i].Read && hasOwnData(states[i], members, known)
	}
	states = slices.Concat(states, unseenVolumes(rr, missing))
	fresh := len(known) == 0 && neverHadMaster(rr, states)
	for i := range states {
		states[i].OfEmptySet = fresh || shareHistory(states[i].IDs, empty)
	}
	return states
}

func missingPods(rr *rrvb2.RedisReplication, pods []corev1.Pod) (missing []corev1.Pod) {
	for i := range int(rr.Spec.GetReplicationCounts("replication")) {
		name := rr.GetStatefulSetName() + "-" + strconv.Itoa(i)
		if !slices.ContainsFunc(pods, func(pod corev1.Pod) bool { return pod.Name == name }) {
			missing = append(missing, corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: rr.Namespace}})
		}
	}
	return missing
}

// unseenVolumes returns the missing pods whose volume can hold data.
func unseenVolumes(rr *rrvb2.RedisReplication, missing []corev1.Pod) (states []PodState) {
	if rr.Spec.Storage == nil {
		return nil
	}
	for _, pod := range missing {
		states = append(states, PodState{Pod: pod})
	}
	return states
}

// history returns the replication ids of the last master of the set that was read with data, and those of the master
// of a set without keys. That takes a look at all pods, else a pod that is back without data would vouch for itself.
func (r *masterRecords) history(rr *rrvb2.RedisReplication, states []PodState) (known, empty []string) {
	if r == nil {
		return nil, nil
	}
	withKeys, without := idsOfMasters(states)
	keys := slices.ContainsFunc(states, func(state PodState) bool { return state.Read && state.Keys > 0 })
	unread := slices.ContainsFunc(states, func(state PodState) bool { return !state.Read })
	all := !unread && len(states) >= int(rr.Spec.GetReplicationCounts("replication"))
	r.change(setKey(rr), func(record *masterRecord) {
		if len(withKeys) > 0 {
			record.ids = withKeys
		}
		if keys {
			record.emptyIDs = nil
		} else if all && len(without) > 0 {
			record.emptyIDs = without
		}
		known, empty = record.ids, record.emptyIDs
	})
	return known, empty
}

func idsOfMasters(states []PodState) (withKeys, without []string) {
	for _, state := range states {
		switch {
		case !state.Read || !state.Master:
		case state.Keys > 0:
			withKeys = append(withKeys, state.IDs...)
		default:
			without = append(without, state.IDs...)
		}
	}
	return withKeys, without
}

// neverHadMaster reports whether the set is new: no master is recorded, no pod has keys, and each one that cannot be
// read did not start yet. The status alone is no proof, it is also cleared when all pods are replicas.
func neverHadMaster(rr *rrvb2.RedisReplication, states []PodState) bool {
	return rr.Status.MasterNode == "" && !slices.ContainsFunc(states, func(state PodState) bool {
		started := state.Pod.Status.Phase != "" && state.Pod.Status.Phase != corev1.PodPending
		return state.Keys > 0 || (!state.Read && started)
	})
}

// hasOwnData tells whether the data of a pod is that of the set. A replica that follows an address of no pod of
// the set must have the history of its master: the address can be that of the lost master, and another set can have
// it by now. So must one that follows a pod of the set and did not reach it yet: its data can be from before. A full
// copy leaves only the id of its source. Before a master was read, only a link that is up to another address is
// refused. One that follows itself has its own data, like a master.
func hasOwnData(data PodState, members k8sutils.RedisReplicationMembers, known []string) bool {
	if data.Upstream == "" || shareHistory(data.IDs, known) {
		return true
	}
	upstream := members.PodOf(data.Upstream)
	if upstream == data.Pod.Name {
		return true
	}
	followsPod := upstream != ""
	if len(known) == 0 {
		return followsPod || !data.Linked
	}
	return followsPod && data.Linked
}

func shareHistory(a, b []string) bool {
	return slices.ContainsFunc(a, func(id string) bool { return slices.Contains(b, id) })
}

type answer[T any] struct {
	at    int
	value T
	err   error
}

// askAll asks at once and returns when ctx ends, with its error for each answer that did not come in time. The
// client itself does not stop then: a TLS dial and a read have their own, longer limits. A nil ask is left out.
func askAll[T any](ctx context.Context, asks []func(context.Context) (T, error)) []answer[T] {
	answers, came, open := make([]answer[T], len(asks)), make(chan answer[T], len(asks)), 0
	for i, ask := range asks {
		answers[i].err = context.DeadlineExceeded
		if ask == nil {
			continue
		}
		open++
		go func() {
			value, err := ask(ctx)
			came <- answer[T]{at: i, value: value, err: err}
		}()
	}
	for ; open > 0; open-- {
		select {
		case one := <-came:
			answers[one.at] = one
		case <-ctx.Done():
			return answers
		}
	}
	return answers
}

// SentinelRef is one Sentinel of a set.
type SentinelRef struct {
	Pod     string
	Service redis.Service
}

// masterRecord is what is known about the loss of a master.
type masterRecord struct {
	asked    time.Time // of the last failover, zero when none can be running
	sentinel string    // that was asked
	tries    int
	unread   time.Time // since when the master is not read, zero when it is
	lost     time.Time // since when it is lost, see masterView
	ready    int       // the ready pods, a change starts the frequent looks anew
	full     time.Time // the last full pass meanwhile
	ids      []string  // the replication ids of the last master that was read with data
	emptyIDs []string  // those of the master when the last look read all pods and none had keys
}

// masterRecords is used by both controllers, which can ask for a failover of the same set.
type masterRecords struct {
	mu   sync.Mutex
	sets map[string]*masterRecord
}

// setKey has the UID: a set that is created again must not get the history of the former one.
func setKey(rr *rrvb2.RedisReplication) string {
	return rr.Namespace + "/" + rr.Name + "/" + string(rr.UID)
}

func (r *masterRecords) change(set string, change func(*masterRecord)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sets == nil {
		r.sets = map[string]*masterRecord{}
	}
	if r.sets[set] == nil {
		r.sets[set] = &masterRecord{}
	}
	change(r.sets[set])
}

// begin returns the Sentinel that was asked before, and false during the pause and after the last try.
func (r *masterRecords) begin(set string, now time.Time) (last string, free bool) {
	r.change(set, func(record *masterRecord) {
		last = record.sentinel
		free = record.tries < failoverTries && (record.asked.IsZero() || now.Sub(record.asked) >= failoverPause)
		if free {
			// The pause begins before the look, so that the other controller does not look at the same time.
			record.asked = now
		}
	})
	return last, free
}

// end keeps the pause only when a failover can be running.
func (r *masterRecords) end(set, sentinel string, started, running bool, now time.Time) {
	r.change(set, func(record *masterRecord) {
		record.asked = time.Time{}
		if running {
			record.asked = now
		}
		if started {
			record.tries++
		}
		if sentinel != "" {
			record.sentinel = sentinel
		}
	})
}

// failoverRequest names a set whose master is lost and whose Sentinels may not start a failover by themselves.
type failoverRequest struct {
	rr        *rrvb2.RedisReplication
	pods      []corev1.Pod
	group     string
	sentinels []SentinelRef
	size      int // of the Sentinel set
}

// forceFailover (FORK) asks one Sentinel for a failover. After a failover that was given up nobody starts
// another one for twice the failover timeout. By then the lost master can be back without data, and the
// replicas, which are linked to its name, copy that. It returns whether a failover can be running now.
func (h *healer) forceFailover(ctx context.Context, req failoverRequest) (running bool, err error) {
	set, asked, started := setKey(req.rr), "", false
	last, free := h.masters.begin(set, h.clock())
	if !free {
		return true, nil
	}
	defer func() { h.masters.end(set, asked, started, running, h.clock()) }()

	logger := log.FromContext(ctx).WithValues("redisReplication", req.rr.Name)
	view := viewMaster(ctx, req)
	if view.running || !view.lost {
		return view.running, nil
	}
	states, err := h.masters.readSet(ctx, h.k8s, h.redis, req.rr, req.pods)
	if err != nil {
		return false, err
	}
	// Also when it is another pod than the one that the Sentinels name: they do not know it yet, and a failover can
	// choose a third one by its offset. What was written to this master would be lost. The normal round names it.
	if at := slices.IndexFunc(states, func(state PodState) bool { return state.Read && state.Master && state.Keys > 0 }); at >= 0 {
		logger.Info("The Sentinels name no master that they reach, but a pod is a master with data, no failover", "named", view.host, "master", states[at].Pod.Name)
		return false, nil
	}
	asked, started, running, err = req.ask(ctx, fitForFailover(ctx, req, states, last))
	return running, err
}

// ask goes on with the next Sentinel only when one refused. started counts as a try.
func (req *failoverRequest) ask(ctx context.Context, sentinels []SentinelRef) (asked string, started, running bool, err error) {
	logger := log.FromContext(ctx).WithValues("redisReplication", req.rr.Name)
	for _, ref := range sentinels {
		asked = ref.Pod
		limited, cancel := context.WithTimeout(ctx, lookLimit)
		err := askAll(limited, []func(context.Context) (struct{}, error){func(ctx context.Context) (struct{}, error) {
			return struct{}{}, ref.Service.SentinelFailover(ctx, req.group)
		}})[0].err
		cancel()
		if err == nil {
			logger.Info("WARNING: the master is lost and no failover is running, asked a Sentinel for one", "sentinel", asked)
			return asked, true, true, nil
		}
		answer := strings.TrimPrefix(err.Error(), "-")
		switch {
		case strings.HasPrefix(answer, "INPROG"):
			return asked, started, true, nil
		case !redis.IsRefused(err):
			// The command may have arrived.
			return asked, started, true, err
		}
		// A Sentinel that does not know the command or may not run it will not do so later.
		started = started || !strings.HasPrefix(answer, "NOGOODSLAVE")
		logger.Info("WARNING: a Sentinel refused to start a failover", "sentinel", asked, "error", answer)
	}
	return asked, started, false, nil
}

// masterView is what the Sentinels say about the master.
type masterView struct {
	host    string
	running bool // a failover
	// lost: one flags it o_down or a majority s_down, and all that do so name the same address.
	lost bool
}

func (v masterView) quiet() bool { return !v.lost && !v.running }

func viewMaster(ctx context.Context, req failoverRequest) masterView {
	return req.view(req.masters(ctx))
}

func (req *failoverRequest) view(masters []map[string]string) masterView {
	named, down, agreed := "", []string{}, false
	for _, fields := range masters {
		if redis.SentinelFailoverInProgress(fields) {
			return masterView{host: addressHost(fields["ip"]), running: true}
		}
		if isPlaceholderAddress(fields["ip"]) {
			continue
		}
		named = addressHost(fields["ip"])
		flags := strings.Split(fields["flags"], ",")
		if slices.Contains(flags, "s_down") || slices.Contains(flags, "o_down") {
			down = append(down, named)
		}
		agreed = agreed || slices.Contains(flags, "o_down")
	}
	if len(down) == 0 {
		return masterView{host: named}
	}
	enough, same := agreed || len(down) >= req.size/2+1, len(slices.Compact(slices.Clone(down))) == 1
	return masterView{host: down[len(down)-1], lost: enough && same}
}

// masters returns what the Sentinels that answer say about the master.
func (req *failoverRequest) masters(ctx context.Context) (masters []map[string]string) {
	ctx, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	asks := make([]func(context.Context) (map[string]string, error), len(req.sentinels))
	for i, ref := range req.sentinels {
		asks[i] = func(ctx context.Context) (map[string]string, error) {
			return req.masterOf(ctx, ref.Service)
		}
	}
	for _, answer := range askAll(ctx, asks) {
		if answer.err == nil && answer.value != nil {
			masters = append(masters, answer.value)
		}
	}
	return masters
}

// WatchMaster (FORK) looks at the master before the rest of a pass, and asks for a failover when it is lost and
// two looks saw no failover running. It has to act before the lost master is back without data. It returns when to
// look again, 0 when the normal period is enough, and whether the rest of the pass can wait for a later look.
func (h *healer) WatchMaster(ctx context.Context, rr *rrvb2.RedisReplication, voters *SentinelVoters) (again time.Duration, skip bool, err error) {
	pods, err := PodsOfStatefulSet(ctx, h.k8s, rr.Namespace, rr.GetStatefulSetName())
	if err != nil {
		return 0, false, err
	}
	req := failoverRequest{rr: rr, pods: pods, group: voters.Group, sentinels: h.sentinelsOf(voters), size: voters.ExpectedSize}
	masters := req.masters(ctx)
	view := req.view(masters)
	if view.host == "" {
		return 0, false, nil
	}
	states, err := h.masters.readSet(ctx, h.k8s, h.redis, rr, pods)
	if err != nil {
		return 0, false, err
	}
	// It comes before all else: when it is late, the Sentinels give this pod up as well.
	if sent, err := h.endSelfLink(ctx, req, masters, states); sent || err != nil {
		return quickLook, err == nil, err
	}
	state, act := stateOf(states, view.host), false
	healthy := state != nil && state.Read && view.quiet()
	ready := len(slices.DeleteFunc(slices.Clone(pods), func(pod corev1.Pod) bool { return !k8sutils.IsRedisPodProbeable(&pod) }))
	h.masters.change(setKey(rr), func(record *masterRecord) {
		if healthy {
			*record = masterRecord{asked: record.asked, sentinel: record.sentinel, ids: record.ids, emptyIDs: record.emptyIDs}
			return
		}
		again, skip, act = record.look(h.clock(), view.lost, ready)
	})
	if act {
		_, err = h.forceFailover(ctx, req)
	}
	return again, canWait(skip, states), err
}

func (h *healer) sentinelsOf(voters *SentinelVoters) (refs []SentinelRef) {
	for _, pod := range voters.Pods {
		if voters.canQuery(&pod) {
			refs = append(refs, SentinelRef{Pod: pod.Name, Service: voters.connect(h.redis, pod)})
		}
	}
	return refs
}

// canWait ends the light looks when a pod says it is the master: it can be back empty, and its replicas soon copy that.
func canWait(skip bool, states []PodState) bool {
	return skip && !slices.ContainsFunc(states, func(state PodState) bool { return state.Read && state.Master })
}

// look notes one look at a master that is not healthy. act is set when it is lost since the look before.
func (r *masterRecord) look(now time.Time, lost bool, ready int) (again time.Duration, skip, act bool) {
	if r.unread.IsZero() {
		// A full pass can take long now: the next looks come first.
		r.full = now
	}
	if r.unread.IsZero() || r.ready != ready {
		r.unread, r.ready = now, ready
	}
	switch {
	case !lost:
		r.lost = time.Time{}
	case r.lost.IsZero():
		r.lost = now
	default:
		act = now.Sub(r.lost) >= quickLook
	}
	again = lookAgain(now.Sub(r.unread))
	skip = again > 0 && now.Sub(r.full) < slowLook
	if !skip {
		r.full = now
	}
	return again, skip, act
}

func lookAgain(unread time.Duration) time.Duration {
	switch {
	case unread < quickLooks:
		return quickLook
	case unread < slowLooks:
		return slowLook
	}
	return 0
}

func stateOf(states []PodState, host string) *PodState {
	for i := range states {
		if podWithHost([]corev1.Pod{states[i].Pod}, host) != nil {
			return &states[i]
		}
	}
	return nil
}

// fitForFailover returns the Sentinels that can only choose a pod of the set that holds data: Sentinel takes
// any entry that is up. The one that was asked before comes first, then those that list no pod twice: such a
// pod is told to replicate from itself for a while.
func fitForFailover(ctx context.Context, req failoverRequest, states []PodState, last string) []SentinelRef {
	ctx, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	var fit []SentinelRef
	rank := map[string]int{}
	asks := make([]func(context.Context) ([]redis.SentinelReplicaState, error), len(req.sentinels))
	for i, ref := range req.sentinels {
		asks[i] = func(ctx context.Context) ([]redis.SentinelReplicaState, error) {
			return ref.Service.SentinelReplicaStates(ctx, req.group)
		}
	}
	for i, answer := range askAll(ctx, asks) {
		ref, entries := req.sentinels[i], answer.value
		if answer.err != nil {
			continue
		}
		up := slices.DeleteFunc(slices.Clone(entries), func(entry redis.SentinelReplicaState) bool { return entry.Down })
		if len(up) == 0 || slices.ContainsFunc(up, func(entry redis.SentinelReplicaState) bool { return !holdsData(states, entry.Host) }) {
			continue
		}
		rank[ref.Pod] = 1
		if len(listedTwice(req.pods, up)) > 0 {
			rank[ref.Pod] = 2
		}
		if ref.Pod == last {
			rank[ref.Pod] = 0
		}
		fit = append(fit, ref)
	}
	slices.SortStableFunc(fit, func(a, b SentinelRef) int { return rank[a.Pod] - rank[b.Pod] })
	return fit
}

func holdsData(states []PodState, host string) bool {
	return slices.ContainsFunc(states, func(state PodState) bool {
		return state.Read && state.Keys > 0 && podWithHost([]corev1.Pod{state.Pod}, host) != nil
	})
}

// failoverAfterReset is for a Sentinel that did not learn its replicas again after its reset. When the master
// was lost in that time, this Sentinel can win the vote, find nothing to promote and give up.
func (h *healer) failoverAfterReset(ctx context.Context, rs *rsvb2.RedisSentinel, rr *rrvb2.RedisReplication, pods []corev1.Pod) {
	req := failoverRequest{rr: rr, pods: pods, group: rs.Spec.RedisSentinelConfig.MasterGroupName, size: int(rs.Spec.GetSentinelCounts("sentinel"))}
	err := forEachSentinelPod(ctx, h.k8s, h.redis, rs, func(pod *corev1.Pod, sentinel redis.Service) error {
		req.sentinels = append(req.sentinels, SentinelRef{Pod: pod.Name, Service: sentinel})
		return nil
	})
	if err == nil {
		_, err = h.forceFailover(ctx, req)
	}
	if err != nil {
		log.FromContext(ctx).Error(err, "Could not start a failover after a reset")
	}
}
