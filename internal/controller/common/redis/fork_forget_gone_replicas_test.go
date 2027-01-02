package redis

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const goneHost = "10.0.0.99"

type goneFixture struct {
	h       *healer
	rs      *rsvb2.RedisSentinel
	k8s     *k8sfake.Clientset
	masters map[string]map[string]string
	peers   map[string][]redisservice.SentinelReplicaState
	states  map[string][]redisservice.SentinelReplicaState
	readErr map[string]error
	resets  []string
	pods    []*corev1.Pod
	// onReset, when set, changes the state of a Sentinel after its reset.
	onReset  func(host string) error
	attached []string // the replicas that the master itself lists
	role     string   // of the master, "master" when empty
	check    func() error
	// connected is what the last check returned.
	connected []string
	unmanaged []UnmanagedReplica
	soon      bool
	lookups   int
	// clock is moved by the tests.
	clock time.Time
	// periods is how often each Sentinel sends INFO; events holds the changes and the resets in order.
	periods   map[string]time.Duration
	periodErr map[string]error
	events    []string
	paused    time.Duration
	onPause   func()
	onRead    func()
	// resetLimit is the time that the last reset had at most.
	resetLimit time.Duration
	// failovers holds the Sentinels that were asked for a failover.
	failovers   []string
	failoverErr map[string]error
	// stopped holds the pods that were told to stop their replication; onMaster runs before a Sentinel names its master.
	stopped  []string
	stopErr  error
	onMaster func()
	masterMu sync.Mutex
	// promoted is the address that a Sentinel gives to clients while its failover is open.
	promoted map[string]string
	data     map[string]redisservice.DataState // of a pod that is missing here: no answer
	ctx      context.Context                   //nolint:containedctx // replaced by a test that reads the log
}

func (f *goneFixture) Connect(info *redisservice.ConnectionInfo) redisservice.Service {
	return &goneSentinel{f: f, host: info.Host}
}

type goneSentinel struct {
	redisservice.Service
	f    *goneFixture
	host string
}

func (s *goneSentinel) SentinelMaster(context.Context, string) (map[string]string, error) {
	s.f.masterMu.Lock()
	defer s.f.masterMu.Unlock()
	if s.f.onMaster != nil {
		s.f.onMaster()
	}
	return s.f.masters[s.host], s.f.readErr[s.host]
}

func (s *goneSentinel) SentinelPeerStates(context.Context, string) ([]redisservice.SentinelReplicaState, error) {
	return s.f.peers[s.host], nil
}

func (s *goneSentinel) SentinelReplicaStates(context.Context, string) ([]redisservice.SentinelReplicaState, error) {
	if s.f.onRead != nil {
		s.f.onRead()
	}
	return s.f.states[s.host], nil
}

func (s *goneSentinel) SentinelInfoPeriod(context.Context) (time.Duration, error) {
	return s.f.periods[s.host], s.f.periodErr[s.host]
}

func (s *goneSentinel) SetSentinelInfoPeriod(ctx context.Context, period time.Duration) error {
	if err := cmp.Or(ctx.Err(), s.f.periodErr[s.host]); err != nil {
		return err
	}
	s.f.events = append(s.f.events, s.host+" "+period.String())
	s.f.periods[s.host] = period
	return nil
}

func (s *goneSentinel) SentinelReset(ctx context.Context, _ string) error {
	if end, ok := ctx.Deadline(); ok {
		s.f.resetLimit = time.Until(end)
	}
	s.f.events = append(s.f.events, s.host+" reset")
	s.f.resets = append(s.f.resets, s.host)
	if s.f.onReset != nil {
		return s.f.onReset(s.host)
	}
	return nil
}

func (s *goneSentinel) ReplicationInfo(context.Context) (string, error) {
	info := "# Replication\r\nrole:" + cmp.Or(s.f.role, "master") + "\r\n"
	for i, host := range s.f.attached {
		info += fmt.Sprintf("slave%d:ip=%s,port=6379,state=online,offset=1,lag=0\r\n", i, host)
	}
	return info, s.f.readErr[s.host]
}

var goneSentinels = []string{"10.0.1.10", "10.0.1.11", "10.0.1.12"}

func liveReplicas(extra ...redisservice.SentinelReplicaState) []redisservice.SentinelReplicaState {
	return append([]redisservice.SentinelReplicaState{{Host: "10.0.0.11"}, {Host: "10.0.0.12"}}, extra...)
}

// newGoneFixture is a healthy set whose three Sentinels all track one more replica at goneHost.
func newGoneFixture(t *testing.T, extra redisservice.SentinelReplicaState) *goneFixture {
	t.Helper()
	rs, rr, objects := newSentinelFixture(goneSentinels...)
	labels := map[string]string{"app": rr.Name, "redis_setup_type": "replication"}
	objects = append(objects, &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: rr.Name, Namespace: "default"},
		Spec:       appsv1.StatefulSetSpec{Selector: &metav1.LabelSelector{MatchLabels: labels}},
	})
	f := &goneFixture{
		rs:      rs,
		masters: map[string]map[string]string{}, peers: map[string][]redisservice.SentinelReplicaState{},
		states: map[string][]redisservice.SentinelReplicaState{}, readErr: map[string]error{},
		periods: map[string]time.Duration{}, periodErr: map[string]error{},
		failoverErr: map[string]error{}, data: map[string]redisservice.DataState{
			"10.0.0.10": {Master: true, Keys: 500},
			"10.0.0.11": {Keys: 500, Upstream: "10.0.0.10"}, "10.0.0.12": {Keys: 500, Upstream: "10.0.0.10"},
		},
	}
	for i, ip := range []string{"10.0.0.10", "10.0.0.11", "10.0.0.12"} {
		pod := newLabeledRedisPod(rr.Name+"-"+string(rune('0'+i)), labels, ip, corev1.PodRunning, true)
		f.pods = append(f.pods, pod)
		objects = append(objects, pod)
	}
	for _, host := range goneSentinels {
		f.masters[host] = map[string]string{"ip": "10.0.0.10", "flags": "master", "num-other-sentinels": "2"}
		f.peers[host] = peersOf(host)
		f.states[host] = liveReplicas(extra)
		f.periods[host] = 10 * time.Second
	}
	f.attached = []string{"10.0.0.11", "10.0.0.12"}
	f.k8s = k8sfake.NewSimpleClientset(objects...)
	f.clock, f.ctx = time.Now(), t.Context()
	f.h = &healer{redis: f, k8s: f.k8s, now: func() time.Time { return f.clock }, pause: func(d time.Duration) {
		f.paused += d
		f.clock = f.clock.Add(d)
		if f.onPause != nil {
			f.onPause()
		}
	}}
	f.k8s.PrependReactor("list", "pods", f.podsByIP)
	f.check = func() (err error) {
		var report ReplicaReport
		report, f.soon, err = f.h.SentinelForgetGoneReplicas(f.ctx, rs, rr)
		f.connected, f.unmanaged = report.Unexpected, report.Unmanaged
		return err
	}
	return f
}

// podsByIP answers a lookup in all namespaces.
func (f *goneFixture) podsByIP(a k8stesting.Action) (bool, runtime.Object, error) {
	if a.GetNamespace() != "" {
		return false, nil, nil
	}
	f.lookups++
	// The fake client ignores field selectors.
	ip, byIP := a.(k8stesting.ListAction).GetListRestrictions().Fields.RequiresExactMatch("status.podIP")
	if !byIP {
		return false, nil, nil
	}
	all, err := f.k8s.Tracker().List(schema.GroupVersionResource{Version: "v1", Resource: "pods"}, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, "")
	if err != nil {
		return true, nil, err
	}
	selected := &corev1.PodList{}
	for _, pod := range all.(*corev1.PodList).Items {
		if pod.Status.PodIP == ip {
			selected.Items = append(selected.Items, pod)
		}
	}
	return true, selected, nil
}

func peersOf(host string) (peers []redisservice.SentinelReplicaState) {
	for _, other := range goneSentinels {
		if other != host {
			peers = append(peers, redisservice.SentinelReplicaState{Host: other})
		}
	}
	return peers
}

func down(age time.Duration) redisservice.SentinelReplicaState {
	return redisservice.SentinelReplicaState{Host: goneHost, Down: true, DownFor: age}
}

func (f *goneFixture) addPod(t *testing.T, namespace string, labels map[string]string) {
	t.Helper()
	pod := newLabeledRedisPod("other-0", labels, goneHost, corev1.PodRunning, true)
	pod.Namespace = namespace
	require.NoError(t, f.k8s.Tracker().Add(pod))
}

func TestForgetGoneReplicasOneSentinelAtATime(t *testing.T) {
	f := newGoneFixture(t, down(2*time.Minute))
	require.NoError(t, f.check())
	require.Equal(t, goneSentinels[:1], f.resets)

	// The first Sentinel has not found its replicas again: the others must wait.
	f.states[goneSentinels[0]] = nil
	require.NoError(t, f.check())
	require.Len(t, f.resets, 1)

	// It found the replicas, but not yet the other Sentinels.
	f.states[goneSentinels[0]] = liveReplicas()
	f.peers[goneSentinels[0]] = append(peersOf(goneSentinels[0])[:1], redisservice.SentinelReplicaState{Host: goneSentinels[2], Down: true})
	require.NoError(t, f.check())
	require.Len(t, f.resets, 1)

	f.peers[goneSentinels[0]] = peersOf(goneSentinels[0])
	require.NoError(t, f.check())
	f.states[goneSentinels[1]] = liveReplicas()
	require.NoError(t, f.check())
	f.states[goneSentinels[2]] = liveReplicas()
	require.NoError(t, f.check())
	require.Equal(t, goneSentinels, f.resets)
}

func TestForgetEntryThatNoLongerBelongsToThisSet(t *testing.T) {
	f := newGoneFixture(t, redisservice.SentinelReplicaState{Host: goneHost, MasterHost: "10.0.9.9"})
	f.addPod(t, "other", map[string]string{"redis_setup_type": "replication"})
	// The entry stays listed: every Sentinel is reset once and no more in this time, with one lookup per pass.
	for range 6 {
		require.NoError(t, f.check())
	}
	require.Equal(t, goneSentinels, f.resets)
	require.Equal(t, 6, f.lookups)
	require.Empty(t, f.connected)
}

func TestReportConnectedReplicaThatDoesNotBelongToThisSet(t *testing.T) {
	f := newGoneFixture(t, redisservice.SentinelReplicaState{Host: goneHost, MasterHost: "10.0.0.10"})
	f.addPod(t, "other", map[string]string{"redis_setup_type": "replication"})
	for range 3 {
		require.NoError(t, f.check())
		require.Equal(t, []string{goneHost}, f.connected)
	}
	require.Empty(t, f.resets)

	// Another entry that is down is still forgotten, on every Sentinel.
	for _, host := range goneSentinels {
		f.states[host] = append(f.states[host], redisservice.SentinelReplicaState{Host: "10.0.0.98", Down: true, DownFor: time.Hour})
	}
	for range 5 {
		require.NoError(t, f.check())
	}
	require.Equal(t, goneSentinels, f.resets)
}

func TestKeepEntryThatOneSentinelSeesConnected(t *testing.T) {
	f := newGoneFixture(t, redisservice.SentinelReplicaState{Host: goneHost})
	f.addPod(t, "other", map[string]string{"redis_setup_type": "replication"})
	f.states[goneSentinels[2]] = liveReplicas(redisservice.SentinelReplicaState{Host: goneHost, MasterHost: "10.0.0.10"})
	require.NoError(t, f.check())
	require.Empty(t, f.resets)
	require.Equal(t, []string{goneHost}, f.connected)
}

func TestForgetGoneReplicasTellsNoCheckFromNoFinding(t *testing.T) {
	f := newGoneFixture(t, down(time.Second))
	require.NoError(t, f.check())
	require.NotNil(t, f.connected)
	require.Empty(t, f.connected)

	f.states[goneSentinels[0]] = nil
	require.NoError(t, f.check())
	require.Nil(t, f.connected)
}

// A running cache of another set can lose its data, an entry that is down cannot do harm at once.
func TestForgetRunningCacheOfAnotherSetFirst(t *testing.T) {
	f := newGoneFixture(t, down(time.Hour))
	f.states[goneSentinels[2]] = liveReplicas(redisservice.SentinelReplicaState{Host: "10.0.0.98"})
	pod := newLabeledRedisPod("other-0", map[string]string{"redis_setup_type": "replication"}, "10.0.0.98", corev1.PodRunning, true)
	pod.Namespace = "other"
	require.NoError(t, f.k8s.Tracker().Add(pod))
	require.NoError(t, f.check())
	require.Equal(t, goneSentinels[2:], f.resets, "only the Sentinel that lists it")
	f.states[goneSentinels[2]] = liveReplicas()
	require.NoError(t, f.check())
	require.Equal(t, []string{goneSentinels[2], goneSentinels[0]}, f.resets)
}

func TestForgetEntryFoundByTheSecondAddressOfAPod(t *testing.T) {
	f := newGoneFixture(t, redisservice.SentinelReplicaState{Host: "fd00::99"})
	pod := newLabeledRedisPod("other-0", map[string]string{"redis_setup_type": "replication"}, "10.0.7.7", corev1.PodRunning, true)
	pod.Namespace, pod.Status.PodIPs = "other", []corev1.PodIP{{IP: "10.0.7.7"}, {IP: "fd00::99"}}
	require.NoError(t, f.k8s.Tracker().Add(pod))
	require.NoError(t, f.check())
	require.Equal(t, goneSentinels, f.resets)
}

func TestForgetReplicaWhoseAddressBelongsToAnotherWorkload(t *testing.T) {
	f := newGoneFixture(t, down(2*time.Minute))
	f.addPod(t, "other", map[string]string{"app": "web"})
	require.NoError(t, f.check())
	require.Equal(t, goneSentinels[:1], f.resets)
}

var changesNothing = map[string]struct {
	extra   redisservice.SentinelReplicaState
	change  func(t *testing.T, f *goneFixture)
	wantErr bool
}{
	"inside the grace time": {extra: down(goneReplicaGrace - time.Second)},
	"a reader that is not managed here answers": {
		extra: redisservice.SentinelReplicaState{Host: goneHost},
		change: func(t *testing.T, f *goneFixture) {
			t.Helper()
			f.addPod(t, "default", map[string]string{"app": "reader"})
		},
	},
	"a pod on the host network answers": {
		extra: redisservice.SentinelReplicaState{Host: goneHost},
		change: func(t *testing.T, f *goneFixture) {
			t.Helper()
			pod := newLabeledRedisPod("other-0", map[string]string{"redis_setup_type": "replication"}, goneHost, corev1.PodRunning, true)
			pod.Namespace, pod.Spec.HostNetwork = "other", true
			require.NoError(t, f.k8s.Tracker().Add(pod))
		},
	},
	"a pod of the set is ready but down for one Sentinel": {extra: down(time.Hour), change: func(_ *testing.T, f *goneFixture) {
		f.states[goneSentinels[1]] = []redisservice.SentinelReplicaState{{Host: "10.0.0.11"}, {Host: "10.0.0.12", Down: true, DownFor: time.Hour}, down(time.Hour)}
	}},
	"a Sentinel counts an old Sentinel instead of a live one": {extra: down(time.Hour), change: func(_ *testing.T, f *goneFixture) {
		f.peers[goneSentinels[1]] = []redisservice.SentinelReplicaState{{Host: goneSentinels[0]}, {Host: "10.0.1.99", Down: true, DownFor: time.Hour}}
	}},
	"a failover runs on another Sentinel": {extra: down(time.Hour), change: func(_ *testing.T, f *goneFixture) {
		f.masters[goneSentinels[1]]["flags"] = "master,failover_in_progress"
	}},
	"the master is down for one Sentinel": {extra: down(time.Hour), change: func(_ *testing.T, f *goneFixture) {
		f.masters[goneSentinels[1]]["flags"] = "s_down,master"
	}},
	"the Sentinels name different masters": {extra: down(time.Hour), change: func(_ *testing.T, f *goneFixture) {
		f.masters[goneSentinels[1]]["ip"] = "10.0.0.11"
		f.states[goneSentinels[1]] = []redisservice.SentinelReplicaState{{Host: "10.0.0.10"}, {Host: "10.0.0.12"}, down(time.Hour)}
	}},
	"a Sentinel cannot be read": {extra: down(time.Hour), wantErr: true, change: func(_ *testing.T, f *goneFixture) {
		f.readErr[goneSentinels[1]] = errors.New("i/o timeout")
	}},
	"a pod of the set only restarts": {
		extra: redisservice.SentinelReplicaState{Host: "10.0.0.12", Down: true, DownFor: time.Hour},
		change: func(t *testing.T, f *goneFixture) {
			t.Helper()
			f.pods[2].Status.Conditions[0].Status = corev1.ConditionFalse
			require.NoError(t, f.k8s.Tracker().Update(schema.GroupVersionResource{Version: "v1", Resource: "pods"}, f.pods[2], "default"))
		},
	},
	"a pod of the set is still missing": {extra: down(time.Hour), change: func(t *testing.T, f *goneFixture) {
		t.Helper()
		require.NoError(t, f.k8s.Tracker().Delete(schema.GroupVersionResource{Version: "v1", Resource: "pods"}, "default", f.pods[2].Name))
	}},
	"the new pod is not tracked yet": {extra: down(time.Hour), change: func(_ *testing.T, f *goneFixture) {
		f.states[goneSentinels[1]] = []redisservice.SentinelReplicaState{{Host: "10.0.0.11"}, down(time.Hour)}
	}},
	"the pods cannot be listed": {extra: down(time.Hour), wantErr: true, change: func(_ *testing.T, f *goneFixture) {
		f.k8s.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("apiserver timeout")
		})
	}},
	"other namespaces may not be listed": {
		extra: redisservice.SentinelReplicaState{Host: goneHost},
		change: func(t *testing.T, f *goneFixture) {
			t.Helper()
			f.addPod(t, "other", map[string]string{"redis_setup_type": "replication"})
			f.k8s.PrependReactor("list", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetNamespace() != "" {
					return false, nil, nil
				}
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", nil)
			})
		},
	},
}

func TestForgetGoneReplicasChangesNothing(t *testing.T) {
	for name, tc := range changesNothing {
		t.Run(name, func(t *testing.T) {
			f := newGoneFixture(t, tc.extra)
			if tc.change != nil {
				tc.change(t, f)
			}
			err := f.check()
			require.Equal(t, tc.wantErr, err != nil, "%v", err)
			require.Empty(t, f.resets)
		})
	}
}

// After a failover a Sentinel can have two entries for the former master: one that it made while the name did
// not resolve, and one by the address that the new master reports.
func TestForgetPodOfTheSetListedTwice(t *testing.T) {
	for _, byName := range []bool{false, true} {
		t.Run(fmt.Sprintf("by name %t", byName), func(t *testing.T) {
			second := "10.0.0.11"
			f := newGoneFixture(t, redisservice.SentinelReplicaState{Host: second})
			if byName {
				second = podHostname("default", f.pods[1].Name)
				for _, host := range goneSentinels {
					f.states[host] = liveReplicas(redisservice.SentinelReplicaState{Host: second})
				}
			}
			require.NoError(t, f.check())
			require.Equal(t, goneSentinels[:1], f.resets, "one Sentinel per pass")
			require.Empty(t, f.connected, "nothing for a person to do")

			// Not while the first one does not track every pod again.
			f.states[goneSentinels[0]] = nil
			require.NoError(t, f.check())
			require.Len(t, f.resets, 1)

			// It stays listed: every Sentinel is reset once and no more in this time.
			f.states[goneSentinels[0]] = liveReplicas(redisservice.SentinelReplicaState{Host: second})
			for range 5 {
				require.NoError(t, f.check())
			}
			require.Equal(t, goneSentinels, f.resets)
			f.clock = f.clock.Add(forgetAgainAfter)
			require.NoError(t, f.check())
			require.Len(t, f.resets, 4)

			for _, host := range goneSentinels {
				f.states[host] = liveReplicas()
			}
			f.clock = f.clock.Add(forgetAgainAfter)
			require.NoError(t, f.check())
			require.Len(t, f.resets, 4)
		})
	}
}

func TestKeepPodListedTwiceDuringAFailover(t *testing.T) {
	f := newGoneFixture(t, redisservice.SentinelReplicaState{Host: "10.0.0.11"})
	f.masters[goneSentinels[2]]["flags"] = "master,failover_in_progress"
	require.NoError(t, f.check())
	require.Empty(t, f.resets)
}

// A second failover soon after the first can leave a new second entry, which must not wait for the hour.
func TestForgetPodListedTwiceAgainAfterItWasListedOnce(t *testing.T) {
	twice := liveReplicas(redisservice.SentinelReplicaState{Host: "10.0.0.11"})
	f := newGoneFixture(t, redisservice.SentinelReplicaState{Host: goneHost})
	for _, host := range goneSentinels {
		f.states[host] = liveReplicas()
	}
	f.states[goneSentinels[0]] = twice
	for range 3 {
		require.NoError(t, f.check())
	}
	require.Equal(t, goneSentinels[:1], f.resets, "the reset did not help: once per hour")

	f.states[goneSentinels[0]] = liveReplicas()
	require.NoError(t, f.check())
	f.states[goneSentinels[0]] = twice
	require.NoError(t, f.check())
	require.Len(t, f.resets, 2)

	// The record of one Sentinel says nothing about another one.
	f.states[goneSentinels[1]] = twice
	for range 3 {
		require.NoError(t, f.check())
	}
	require.Equal(t, []string{goneSentinels[0], goneSentinels[0], goneSentinels[1]}, f.resets)
}
