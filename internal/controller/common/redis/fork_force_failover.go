package redis

import (
	"cmp"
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
	// Foreign is set when it follows an address that is not known to belong to the set.
	Foreign bool
}

// ReadSet asks all pods at once. More hosts than those of the pods can belong to the set: the address that a
// lost master had. A replica that follows any other address may hold the data of another set.
func ReadSet(ctx context.Context, k8s kubernetes.Interface, client redis.Client, rr *rrvb2.RedisReplication, pods []corev1.Pod, own ...string) ([]PodState, error) {
	ctx, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	password, err := GetPassword(ctx, k8s, rr.Namespace, rr.Spec.KubernetesConfig.ExistingPasswordSecret)
	if err != nil {
		return nil, err
	}
	var missing []corev1.Pod
	for i := range int(rr.Spec.GetReplicationCounts("replication")) {
		name := rr.GetStatefulSetName() + "-" + strconv.Itoa(i)
		if !slices.ContainsFunc(pods, func(pod corev1.Pod) bool { return pod.Name == name }) {
			missing = append(missing, corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: rr.Namespace}})
		}
	}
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
			continue
		}
		data := answer.value
		states[i].DataState = data
		states[i].Foreign = data.Upstream != "" && members.PodOf(data.Upstream) == "" && !slices.Contains(own, data.Upstream)
		states[i].Read = !data.Busy && !states[i].Foreign
	}
	// The volume of a pod that does not exist now can hold data.
	if rr.Spec.Storage != nil {
		for _, pod := range missing {
			states = append(states, PodState{Pod: pod})
		}
	}
	return states, nil
}

// readSet is ReadSet that also knows a replica whose link to the address of the lost master looks up for a while:
// it has the history that the own master had. The address alone proves nothing, another set can have it by now.
func (h *healer) readSet(ctx context.Context, rr *rrvb2.RedisReplication, pods []corev1.Pod, own ...string) ([]PodState, error) {
	states, err := ReadSet(ctx, h.k8s, h.redis, rr, pods, own...)
	h.masters.change(rr.Namespace+"/"+rr.Name, func(record *masterRecord) {
		var ids []string
		for _, state := range states {
			if state.Read && state.Master && state.Keys > 0 {
				ids = append(ids, state.IDs...)
			}
		}
		if len(ids) > 0 {
			record.ids = ids
		}
		for i, state := range states {
			if state.Foreign && !state.Busy && shareHistory(state.IDs, record.ids) {
				states[i].Foreign, states[i].Read = false, true
			}
		}
	})
	return states, err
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
}

// masterRecords is used by both controllers, which can ask for a failover of the same set.
type masterRecords struct {
	mu   sync.Mutex
	sets map[string]*masterRecord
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
	set, asked, started := req.rr.Namespace+"/"+req.rr.Name, "", false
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
	master := view.host
	states, err := h.readSet(ctx, req.rr, req.pods, master)
	if err != nil {
		return false, err
	}
	if state := stateOf(states, master); state != nil && state.Read && state.Master && state.Keys > 0 {
		logger.Info("The Sentinels do not reach the master, but it answers with data, no failover", "master", state.Pod.Name)
		return false, nil
	}
	for _, ref := range fitForFailover(ctx, req, states, last) {
		asked = ref.Pod
		limited, cancel := context.WithTimeout(ctx, lookLimit)
		err := askAll(limited, []func(context.Context) (struct{}, error){func(ctx context.Context) (struct{}, error) {
			return struct{}{}, ref.Service.SentinelFailover(ctx, req.group)
		}})[0].err
		cancel()
		answer := ""
		if err != nil {
			answer = strings.TrimPrefix(err.Error(), "-")
		}
		switch {
		case err == nil:
			started = true
			logger.Info("WARNING: the master is lost and no failover is running, asked a Sentinel for one", "sentinel", ref.Pod, "master", master)
			return true, nil
		case strings.HasPrefix(answer, "INPROG"):
			return true, nil
		case !redis.IsRefused(err):
			// The command may have arrived.
			return true, err
		}
		// A Sentinel that does not know the command or may not run it will not do so later.
		started = started || !strings.HasPrefix(answer, "NOGOODSLAVE")
		logger.Info("WARNING: a Sentinel refused to start a failover", "sentinel", ref.Pod, "error", answer)
	}
	return false, nil
}

// masterView is what the Sentinels say about the master.
type masterView struct {
	host    string
	running bool // a failover
	// lost: one flags it o_down or a majority s_down, and all that do so name the same address.
	lost bool
}

func viewMaster(ctx context.Context, req failoverRequest) masterView {
	ctx, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	asks := make([]func(context.Context) (map[string]string, error), len(req.sentinels))
	for i, ref := range req.sentinels {
		asks[i] = func(ctx context.Context) (map[string]string, error) {
			return ref.Service.SentinelMaster(ctx, req.group)
		}
	}
	named, downHost, down, agreed, same := "", "", 0, false, true
	for _, answer := range askAll(ctx, asks) {
		fields := answer.value
		if answer.err != nil {
			continue
		}
		if redis.SentinelFailoverInProgress(fields) {
			return masterView{host: addressHost(fields["ip"]), running: true}
		}
		if fields == nil || isPlaceholderAddress(fields["ip"]) {
			continue
		}
		named = addressHost(fields["ip"])
		flags := strings.Split(fields["flags"], ",")
		if !slices.Contains(flags, "s_down") && !slices.Contains(flags, "o_down") {
			continue
		}
		same = same && (downHost == "" || downHost == named)
		downHost = named
		down++
		agreed = agreed || slices.Contains(flags, "o_down")
	}
	return masterView{host: cmp.Or(downHost, named), lost: down > 0 && same && (agreed || down >= req.size/2+1)}
}

// WatchMaster (FORK) looks at the master before the rest of a pass, and asks for a failover when it is lost and
// two looks saw no failover running. It has to act before the lost master is back without data. It returns when to
// look again, 0 when the normal period is enough, and whether the rest of the pass can wait for a later look.
func (h *healer) WatchMaster(ctx context.Context, rr *rrvb2.RedisReplication, voters *SentinelVoters) (again time.Duration, skip bool, err error) {
	pods, err := PodsOfStatefulSet(ctx, h.k8s, rr.Namespace, rr.GetStatefulSetName())
	if err != nil {
		return 0, false, err
	}
	req := failoverRequest{rr: rr, pods: pods, group: voters.Group, size: voters.ExpectedSize}
	for _, pod := range voters.Pods {
		if voters.canQuery(&pod) {
			req.sentinels = append(req.sentinels, SentinelRef{Pod: pod.Name, Service: voters.connect(h.redis, pod)})
		}
	}
	view := viewMaster(ctx, req)
	if view.host == "" {
		return 0, false, nil
	}
	states, err := h.readSet(ctx, rr, pods, view.host)
	if err != nil {
		return 0, false, err
	}
	state, now, act := stateOf(states, view.host), h.clock(), false
	h.masters.change(rr.Namespace+"/"+rr.Name, func(record *masterRecord) {
		if state != nil && state.Read && !view.lost && !view.running {
			*record = masterRecord{asked: record.asked, sentinel: record.sentinel, ids: record.ids}
			return
		}
		ready := len(pods) - len(slices.DeleteFunc(slices.Clone(pods), func(pod corev1.Pod) bool { return k8sutils.IsRedisPodProbeable(&pod) }))
		if record.unread.IsZero() {
			// A full pass can take long now: the next looks come first.
			record.full = now
		}
		if record.unread.IsZero() || record.ready != ready {
			record.unread, record.ready = now, ready
		}
		switch {
		case !view.lost:
			record.lost = time.Time{}
		case record.lost.IsZero():
			record.lost = now
		default:
			act = now.Sub(record.lost) >= quickLook
		}
		switch age := now.Sub(record.unread); {
		case age < quickLooks:
			again = quickLook
		case age < slowLooks:
			again = slowLook
		}
		skip = again > 0 && now.Sub(record.full) < slowLook
		if !skip {
			record.full = now
		}
	})
	if act {
		_, err = h.forceFailover(ctx, req)
	}
	return again, skip, err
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
