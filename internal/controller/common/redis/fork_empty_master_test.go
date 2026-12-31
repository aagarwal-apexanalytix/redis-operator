package redis

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	commonapi "github.com/OT-CONTAINER-KIT/redis-operator/api/common/v1beta2"
	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	common "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common"
	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
)

func (s *goneSentinel) SentinelFailover(context.Context, string) error {
	s.f.failovers = append(s.f.failovers, s.host)
	return s.f.failoverErr[s.host]
}

func (s *goneSentinel) DataState(context.Context) (redisservice.DataState, error) {
	state, found := s.f.data[s.host]
	if !found {
		return state, errors.New("i/o timeout")
	}
	return state, nil
}

const lostMaster = "10.0.0.10"

func replicasOfTheOthers(f *goneFixture, entries ...redisservice.SentinelReplicaState) {
	f.states[goneSentinels[1]], f.states[goneSentinels[2]] = entries, entries
}

var lostAfterReset = []struct {
	name  string
	setup func(f *goneFixture)
	want  []string
}{
	{name: "the others list the pod twice too", want: []string{goneSentinels[1]}},
	{name: "one lists it once", want: []string{goneSentinels[2]}, setup: func(f *goneFixture) { f.states[goneSentinels[2]] = liveReplicas() }},
	{name: "a majority sees the master down, not agreed yet", want: []string{goneSentinels[1]}, setup: func(f *goneFixture) {
		f.masters[goneSentinels[1]]["flags"], f.masters[goneSentinels[2]]["flags"] = "s_down,master", "s_down,master"
	}},
	{name: "only one sees the master down", setup: func(f *goneFixture) {
		f.masters[goneSentinels[1]]["flags"], f.masters[goneSentinels[2]]["flags"] = "s_down,master", "master"
	}},
	{name: "the master is up", setup: func(f *goneFixture) {
		f.masters[goneSentinels[1]]["flags"], f.masters[goneSentinels[2]]["flags"] = "master", "master"
	}},
	{name: "the master answers with data", setup: func(f *goneFixture) {
		f.data[lostMaster] = redisservice.DataState{Master: true, Keys: 500}
	}},
	{name: "another pod is a working master already", setup: func(f *goneFixture) {
		f.data["10.0.0.12"] = redisservice.DataState{Master: true, Keys: 500}
	}},
	{name: "another pod is an empty master", setup: func(f *goneFixture) {
		f.data["10.0.0.12"] = redisservice.DataState{Master: true}
	}},
	{name: "the master came back empty", want: []string{goneSentinels[1]}, setup: func(f *goneFixture) {
		f.data[lostMaster] = redisservice.DataState{Master: true}
	}},
	{name: "a failover is running", setup: func(f *goneFixture) {
		f.masters[goneSentinels[2]]["flags"] = "s_down,o_down,master,failover_in_progress"
	}},
	{name: "a failover started meanwhile", want: []string{goneSentinels[1]}, setup: func(f *goneFixture) {
		f.failoverErr[goneSentinels[1]] = refusal("INPROG Failover already in progress")
	}},
	{name: "one has no good replica", want: []string{goneSentinels[1], goneSentinels[2]}, setup: func(f *goneFixture) {
		f.failoverErr[goneSentinels[1]] = refusal("NOGOODSLAVE No suitable replica to promote")
	}},
	{name: "no answer, the command may have arrived", want: []string{goneSentinels[1]}, setup: func(f *goneFixture) {
		f.failoverErr[goneSentinels[1]] = errors.New("i/o timeout")
	}},
	{name: "the replicas are down", setup: func(f *goneFixture) {
		replicasOfTheOthers(f, redisservice.SentinelReplicaState{Host: "10.0.0.11", Down: true}, redisservice.SentinelReplicaState{Host: "10.0.0.12", Down: true})
	}},
	{name: "a cache of another set could be chosen", setup: func(f *goneFixture) {
		replicasOfTheOthers(f, liveReplicas(redisservice.SentinelReplicaState{Host: "10.0.0.50"})...)
	}},
	{name: "an empty replica could be chosen", setup: func(f *goneFixture) {
		f.data["10.0.0.12"] = redisservice.DataState{Upstream: lostMaster}
	}},
	{name: "a replica that still loads could be chosen", setup: func(f *goneFixture) {
		f.data["10.0.0.12"] = redisservice.DataState{Keys: 500, Busy: true}
	}},
	{name: "a replica that follows another set could be chosen", setup: func(f *goneFixture) {
		f.data["10.0.0.12"] = redisservice.DataState{Keys: 500, Upstream: "10.0.0.50", Linked: true}
	}},
}

// The master is lost right after a Sentinel was reset. That Sentinel knows no replica, can win the vote and
// give up, and then nobody starts a failover for twice the failover timeout.
func TestFailoverWhenTheMasterIsLostRightAfterAReset(t *testing.T) {
	first, second, third := goneSentinels[0], goneSentinels[1], goneSentinels[2]
	twice := redisservice.SentinelReplicaState{Host: "10.0.0.11"}
	for _, tc := range lostAfterReset {
		t.Run(tc.name, func(t *testing.T) {
			f := newGoneFixture(t, twice)
			f.onReset = func(host string) error {
				f.states[host] = nil
				delete(f.data, lostMaster)
				f.masters[second]["flags"], f.masters[third]["flags"] = "s_down,o_down,master", "s_down,o_down,master"
				if tc.setup != nil {
					tc.setup(f)
				}
				return nil
			}
			require.NoError(t, f.check())
			require.Equal(t, []string{first}, f.resets)
			require.Equal(t, tc.want, f.failovers)
		})
	}
	t.Run("the replicas come back in time", func(t *testing.T) {
		f := newGoneFixture(t, twice)
		f.onReset = func(host string) error { f.states[host] = liveReplicas(); return nil }
		require.NoError(t, f.check())
		require.Empty(t, f.failovers)
	})
}

// Only the Sentinel that leads a failover knows about it, so nobody asks another one meanwhile.
func TestOneFailoverPerSetAtATime(t *testing.T) {
	now, records := time.Now(), &masterRecords{}
	free := func(set string, at time.Time) bool { _, free := records.begin(set, at); return free }
	require.True(t, free("a", now))
	require.False(t, free("a", now), "the other controller looks at the same set")
	require.True(t, free("b", now), "another set")
	records.end("a", "", false, false, now)
	for range failoverTries {
		require.True(t, free("a", now))
		records.end("a", "sentinel-1", true, true, now)
		require.False(t, free("a", now.Add(failoverPause-time.Second)))
		now = now.Add(failoverPause)
	}
	last, again := records.begin("a", now)
	require.False(t, again, "no more tries")
	require.Equal(t, "sentinel-1", last, "the same Sentinel first")
}

func flagAll(f *goneFixture, flags string) {
	for _, host := range goneSentinels {
		f.masters[host]["flags"] = flags
	}
}

func startWatch(t *testing.T) (*goneFixture, func() (time.Duration, bool)) {
	t.Helper()
	f := newGoneFixture(t, redisservice.SentinelReplicaState{Host: "10.0.0.11"})
	rr, _ := newReplicationFixture(lostMaster, "10.0.0.11", "10.0.0.12")
	voters, err := StandaloneSentinelVoters(t.Context(), f.k8s, f.rs)
	require.NoError(t, err)
	return f, func() (time.Duration, bool) {
		again, skip, err := f.h.WatchMaster(t.Context(), rr, voters)
		require.NoError(t, err)
		return again, skip
	}
}

// Another failover was given up: nobody was reset. The replicas are asked for while the master is gone.
func TestFailoverWhileTheMasterIsGone(t *testing.T) {
	t.Run("healthy", func(t *testing.T) {
		f, look := startWatch(t)
		again, skip := look()
		require.Zero(t, again)
		require.False(t, skip)
		require.Empty(t, f.failovers)
	})
	t.Run("the Sentinels see it later than the operator", func(t *testing.T) {
		f, look := startWatch(t)
		delete(f.data, lostMaster)
		again, skip := look()
		require.Equal(t, quickLook, again, "no flag yet")
		require.True(t, skip)
		f.clock = f.clock.Add(quickLook)
		flagAll(f, "s_down,o_down,master")
		look()
		require.Empty(t, f.failovers, "Sentinel can start one by itself")
		f.clock = f.clock.Add(quickLook)
		look()
		require.Equal(t, goneSentinels[:1], f.failovers)
		f.clock = f.clock.Add(quickLook)
		look()
		require.Len(t, f.failovers, 1, "the pause")
	})
	t.Run("Sentinel starts one between the looks", func(t *testing.T) {
		f, look := startWatch(t)
		delete(f.data, lostMaster)
		flagAll(f, "s_down,o_down,master")
		look()
		f.masters[goneSentinels[1]]["flags"] = "s_down,o_down,master,failover_in_progress"
		f.clock = f.clock.Add(quickLook)
		look()
		flagAll(f, "s_down,o_down,master")
		f.clock = f.clock.Add(quickLook)
		look()
		require.Empty(t, f.failovers, "two looks without one are needed again")
	})
}

func TestWatchOfAMasterThatNeverComesBack(t *testing.T) {
	f, look := startWatch(t)
	delete(f.data, lostMaster)
	flagAll(f, "s_down,o_down,master")
	full, begin := 0, f.clock
	for f.clock.Sub(begin) < slowLooks {
		again, skip := look()
		want := quickLook
		if f.clock.Sub(begin) >= quickLooks {
			want = slowLook
		}
		require.Equal(t, want, again)
		if !skip {
			full++
		}
		f.clock = f.clock.Add(again)
	}
	require.Len(t, f.failovers, failoverTries)
	require.LessOrEqual(t, full, int(slowLooks/slowLook), "the other steps run at most every 10 s")
	require.Greater(t, full, 30, "but they do run")
	again, skip := look()
	require.Zero(t, again, "the normal period")
	require.False(t, skip)
}

// The former master comes back empty and says role:master while two pods still have the data.
func TestGetMasterFromReplicationRefusesAnEmptyMaster(t *testing.T) {
	const empty, holder, other = "10.0.0.10", "10.0.0.11", "10.0.0.12"
	online := func(host string) string {
		return "role:master\r\nconnected_slaves:1\r\nslave0:ip=" + host + ",port=6379,state=online,offset=1,lag=0\r\n"
	}
	for _, tc := range []struct {
		name  string
		setup func(c *fakeRedisClient)
		want  string
	}{
		{name: "two others hold data", setup: func(c *fakeRedisClient) { c.keyCountByHost = map[string]int64{holder: 500, other: 500} }},
		{name: "the keys of another pod cannot be read", setup: func(c *fakeRedisClient) {
			c.keyCountErrByHost = map[string]error{other: errors.New("i/o timeout")}
		}},
		{name: "it says master, but its own keys cannot be read", setup: func(c *fakeRedisClient) {
			c.keyCountErrByHost = map[string]error{empty: errors.New("i/o timeout")}
		}},
		{name: "one was emptied by it, the other holds the last copy", setup: func(c *fakeRedisClient) {
			c.keyCountByHost = map[string]int64{other: 500}
			c.infoByHost = map[string]string{empty: online(holder)}
		}},
		{name: "all are empty", want: "example-replication-0", setup: func(*fakeRedisClient) {}},
		{name: "it holds data", want: "example-replication-0", setup: func(c *fakeRedisClient) {
			c.keyCountByHost = map[string]int64{empty: 1, holder: 500, other: 500}
		}},
		// FLUSHALL reaches a replica that is online a moment later.
		{name: "flushed, the replica with keys follows", want: "example-replication-0", setup: func(c *fakeRedisClient) {
			c.keyCountByHost = map[string]int64{other: 500}
			c.infoByHost = map[string]string{empty: online(other)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr, objects := newReplicationFixture(empty, holder, other)
			client := &fakeRedisClient{isMasterByHost: map[string]bool{empty: true, holder: false, other: false}}
			tc.setup(client)
			c := &checker{redis: client, k8s: k8sfake.NewSimpleClientset(objects...)}
			master, err := c.GetMasterFromReplication(t.Context(), rr)
			require.NoError(t, err)
			require.Equal(t, tc.want, master.Name)
		})
	}
	// The node of a replica is gone. A set that is really empty keeps the master that it had.
	for published, want := range map[bool]string{true: "example-replication-0", false: ""} {
		t.Run(fmt.Sprintf("another pod is not ready, published %t", published), func(t *testing.T) {
			rr, objects := newReplicationFixture(empty, holder, other)
			if published {
				metav1.SetMetaDataLabel(&objects[1].(*corev1.Pod).ObjectMeta, common.RedisRoleLabelKey, common.RedisRoleLabelMaster)
			}
			objects[3].(*corev1.Pod).Status.Conditions[0].Status = corev1.ConditionFalse
			client := &fakeRedisClient{isMasterByHost: map[string]bool{empty: true}, infoByHost: map[string]string{empty: online(holder)}}
			c := &checker{redis: client, k8s: k8sfake.NewSimpleClientset(objects...)}
			master, err := c.GetMasterFromReplication(t.Context(), rr)
			require.NoError(t, err)
			require.Equal(t, want, master.Name)
		})
	}
}

const (
	backIP, holderIP, otherIP    = "10.0.0.10", "10.0.0.11", "10.0.0.12"
	backPod, holderPod, otherPod = "example-replication-0", "example-replication-1", "example-replication-2"
)

func infoOfReplica(id string, offset int, more string) string {
	return fmt.Sprintf("master_replid:%s\r\nmaster_repl_offset:%d\r\n%s", id, offset, more)
}

func infoOfMaster(host, state string) string {
	return "connected_slaves:1\r\nslave0:ip=" + host + ",port=6379,state=" + state + "\r\n"
}

var emptyMasterCases = []struct {
	name            string
	setup           func(c *fakeRedisClient, rr *rrvb2.RedisReplication, pods []*corev1.Pod)
	named           string
	promote         string
	others, holders []string
	unread          []string
	accepted, label bool // label: the pod keeps the master label
}{
	{name: "the highest offset", promote: otherPod, others: []string{holderPod}, holders: []string{holderPod, otherPod}},
	{name: "the recorded name does not matter", promote: otherPod, others: []string{holderPod}, holders: []string{holderPod, otherPod}, setup: func(_ *fakeRedisClient, rr *rrvb2.RedisReplication, _ []*corev1.Pod) {
		rr.Status.MasterNode = backPod
	}},
	{name: "the pod with data that is a master already, not its replica with a higher offset", named: backIP, promote: holderPod, others: []string{otherPod}, holders: []string{holderPod, otherPod}, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.isMasterByHost[holderIP] = true
	}},
	{name: "two masters with data", named: backIP, holders: []string{holderPod, otherPod}, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.isMasterByHost[holderIP], c.isMasterByHost[otherIP] = true, true
	}},
	{name: "the Sentinels name another pod with data", named: holderIP, accepted: true, label: true},
	{name: "all are empty", accepted: true, label: true, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.keyCountByHost = nil
	}},
	{name: "different histories", holders: []string{holderPod, otherPod}, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.infoByHost[otherIP] = infoOfReplica("b", 20, "")
	}},
	{name: "the older history is known", promote: otherPod, others: []string{holderPod}, holders: []string{holderPod, otherPod}, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.infoByHost[otherIP] = infoOfReplica("b", 20, "master_replid2:a\r\n")
	}},
	{name: "one was emptied by it, the other holds the last copy", holders: []string{otherPod}, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.keyCountByHost[holderIP] = 0
		c.infoByHost[backIP] = infoOfMaster(holderIP, "online")
	}},
	{name: "a replica waits for its copy of nothing", holders: []string{holderPod, otherPod}, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.infoByHost[backIP] = infoOfMaster(holderIP, "wait_bgsave")
	}},
	{name: "one follows another set", holders: []string{otherPod}, unread: []string{holderPod}, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.infoByHost[holderIP] = infoOfReplica("a", 99, "master_host:10.0.9.9\r\nmaster_link_status:up\r\n")
	}},
	{name: "one pod cannot be read", holders: []string{otherPod}, unread: []string{holderPod}, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.errByHost = map[string]error{holderIP: errors.New("i/o timeout")}
	}},
	{name: "the same, and the Sentinels name the empty pod", named: backIP, promote: otherPod, holders: []string{otherPod}, unread: []string{holderPod}, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.errByHost = map[string]error{holderIP: errors.New("i/o timeout")}
	}},
	{name: "no pod with data can be read, a new master", unread: []string{holderPod}, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, pods []*corev1.Pod) {
		c.keyCountByHost, c.errByHost = nil, map[string]error{holderIP: errors.New("i/o timeout")}
		pods[0].Labels = map[string]string{"app": "example-replication"}
	}},
	{name: "the same, the master that the set had", accepted: true, label: true, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.keyCountByHost, c.errByHost = nil, map[string]error{holderIP: errors.New("i/o timeout")}
	}},
	{name: "really empty, the node of the master is lost and Sentinel promoted a replica", named: backIP, accepted: true, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, pods []*corev1.Pod) {
		c.keyCountByHost, c.errByHost = nil, map[string]error{holderIP: errors.New("i/o timeout")}
		c.infoByHost[backIP] = infoOfReplica("b", 5, "master_replid2:a\r\n")
		pods[0].Labels = map[string]string{"app": "example-replication"}
	}},
	{name: "the same with storage: a master that loads its file has a second id too", named: backIP, unread: []string{holderPod}, setup: func(c *fakeRedisClient, rr *rrvb2.RedisReplication, pods []*corev1.Pod) {
		c.keyCountByHost, c.errByHost = nil, map[string]error{holderIP: errors.New("i/o timeout")}
		c.infoByHost[backIP] = infoOfReplica("b", 5, "master_replid2:a\r\n")
		pods[0].Labels = map[string]string{"app": "example-replication"}
		rr.Spec.Storage = &commonapi.Storage{}
	}},
	{name: "promoted without keys, a pod that can be read has data", named: backIP, promote: otherPod, others: []string{holderPod}, holders: []string{holderPod, otherPod}, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ []*corev1.Pod) {
		c.infoByHost[backIP] = infoOfReplica("b", 5, "master_replid2:a\r\n")
	}},
	{name: "a pod of a lost node was created again and waits for a node", accepted: true, setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, pods []*corev1.Pod) {
		c.keyCountByHost = nil
		pods[0].Labels = map[string]string{"app": "example-replication"}
		pods[1].Status = corev1.PodStatus{Phase: corev1.PodPending}
	}},
	{name: "the same with a volume", unread: []string{holderPod}, setup: func(c *fakeRedisClient, rr *rrvb2.RedisReplication, pods []*corev1.Pod) {
		rr.Status.MasterNode = holderPod
		c.keyCountByHost = nil
		pods[0].Labels = map[string]string{"app": "example-replication"}
		pods[1].Status = corev1.PodStatus{Phase: corev1.PodPending}
		pods[1].Spec.Volumes = []corev1.Volume{{VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{}}}}
	}},
}

// The former master is back without data and the replication controller asks what to do.
func TestRefuseEmptyMaster(t *testing.T) {
	for _, tc := range emptyMasterCases {
		t.Run(tc.name, func(t *testing.T) {
			rr, objects := newReplicationFixture(backIP, holderIP, otherIP)
			var pods []*corev1.Pod
			for _, object := range objects {
				if pod, ok := object.(*corev1.Pod); ok {
					pod.UID = types.UID(pod.Name)
					pods = append(pods, pod)
				}
			}
			metav1.SetMetaDataLabel(&pods[0].ObjectMeta, common.RedisRoleLabelKey, common.RedisRoleLabelMaster)
			client := &fakeRedisClient{
				isMasterByHost: map[string]bool{backIP: true},
				keyCountByHost: map[string]int64{holderIP: 500, otherIP: 500},
				infoByHost:     map[string]string{holderIP: infoOfReplica("a", 10, ""), otherIP: infoOfReplica("a", 20, "")},
			}
			if tc.setup != nil {
				tc.setup(client, rr, pods)
			}
			k8s := k8sfake.NewSimpleClientset(objects...)
			got, err := (&healer{redis: client, k8s: k8s}).RefuseEmptyMaster(t.Context(), rr, tc.named)
			require.NoError(t, err)
			pod, err := k8s.CoreV1().Pods("default").Get(t.Context(), backPod, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, tc.label, pod.Labels[common.RedisRoleLabelKey] == common.RedisRoleLabelMaster)
			if tc.accepted {
				require.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			require.Equal(t, []any{backPod, tc.promote, tc.others, tc.holders, tc.unread}, []any{got.Master, got.Promote, got.Others, got.Holders, got.Unread})
			require.Contains(t, got.Error(), "write one key")
		})
	}
}

func TestMissingPodWithStorageCanHoldData(t *testing.T) {
	rr, objects := newReplicationFixture("10.0.0.10", "10.0.0.11")
	rr.Spec.Size = ptr.To(int32(3))
	h := &healer{redis: &fakeRedisClient{isMasterByHost: map[string]bool{"10.0.0.10": true}}, k8s: k8sfake.NewSimpleClientset(objects...)}
	got, err := h.RefuseEmptyMaster(t.Context(), rr, "")
	require.NoError(t, err)
	require.Nil(t, got, "without storage it is empty")
	rr.Spec.Storage = &commonapi.Storage{}
	got, err = h.RefuseEmptyMaster(t.Context(), rr, "")
	require.NoError(t, err)
	require.Nil(t, got, "a new set: its pods are created one after the other")
	rr.Status.MasterNode = "example-replication-2"
	got, err = h.RefuseEmptyMaster(t.Context(), rr, "")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, []string{"example-replication-2"}, got.Unread)
}

// The master is back without data at a new address and another set can have the old one: 10.0.9.9.
func TestReplicaOfAnUnknownAddressNeedsTheHistoryOfTheLostMaster(t *testing.T) {
	const own, foreign = "master_replid:a\r\n", "master_replid:c\r\n"
	for _, tc := range []struct {
		name, history, link, named string
		host                       string // that it follows, "" for 10.0.9.9
		restarted                  bool   // the operator, so it has read no master with data
		promote                    string
	}{
		{name: "own history, linked back to our pod, not synced", history: own, host: backIP, link: "down", named: backIP, promote: holderPod},
		{name: "foreign history, linked back to our pod, not synced", history: foreign, host: backIP, link: "down", named: backIP},
		{name: "own history, link up", history: own, link: "up", named: backIP, promote: holderPod},
		{name: "own history, link down", history: own, link: "down", named: backIP, promote: holderPod},
		{name: "foreign history, link up", history: foreign, link: "up", named: backIP},
		{name: "foreign history, the Sentinels name that address", history: foreign, link: "up", named: "10.0.9.9"},
		{name: "foreign copy, the link was lost after it", history: foreign, link: "down", named: backIP},
		{name: "operator restarted, link up", history: own, link: "up", named: backIP, restarted: true},
		{name: "operator restarted, link down", history: own, link: "down", named: backIP, restarted: true, promote: holderPod},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr, objects := newReplicationFixture(backIP, holderIP)
			rr.Spec.Size = ptr.To(int32(2))
			client := &fakeRedisClient{
				isMasterByHost: map[string]bool{backIP: true},
				keyCountByHost: map[string]int64{backIP: 500, holderIP: 500},
				infoByHost:     map[string]string{backIP: own, holderIP: own},
			}
			h := &healer{redis: client, k8s: k8sfake.NewSimpleClientset(objects...)}
			if !tc.restarted {
				got, err := h.RefuseEmptyMaster(t.Context(), rr, backIP)
				require.NoError(t, err)
				require.Nil(t, got)
			}
			client.keyCountByHost[backIP] = 0
			client.infoByHost[backIP] = "master_replid:b\r\n"
			client.infoByHost[holderIP] = tc.history + "master_host:" + cmp.Or(tc.host, "10.0.9.9") + "\r\nmaster_link_status:" + tc.link + "\r\n"
			for range 2 {
				got, err := h.RefuseEmptyMaster(t.Context(), rr, tc.named)
				require.NoError(t, err)
				require.NotNil(t, got)
				require.Equal(t, tc.promote, got.Promote)
			}
		})
	}
}

// Both controllers must judge a set by the same history.
func TestCheckerSharesTheHistoryOfTheHealer(t *testing.T) {
	h := &healer{}
	c, ok := NewCheckerFor(h, k8sfake.NewSimpleClientset()).(*checker)
	require.True(t, ok)
	require.Same(t, &h.masters, c.masters)
}

// A replica that follows the name of a pod whose object is gone follows no other set.
func TestReplicaOfAPodThatDoesNotExistNow(t *testing.T) {
	rr, objects := newReplicationFixture("10.0.0.10", "10.0.0.11")
	rr.Spec.Size = ptr.To(int32(3))
	client := &fakeRedisClient{infoByHost: map[string]string{
		"10.0.0.11": "master_host:" + podHostname("default", "example-replication-2") + "\r\nmaster_link_status:up\r\n",
	}}
	states, err := (&masterRecords{}).readSet(t.Context(), k8sfake.NewSimpleClientset(objects...), client, rr, []corev1.Pod{*objects[1].(*corev1.Pod), *objects[2].(*corev1.Pod)})
	require.NoError(t, err)
	require.Len(t, states, 2)
	require.True(t, states[1].Read)
}

// The Sentinels name the pod that is back without data.
func TestNamedEmptyMasterIsRefused(t *testing.T) {
	for keys, want := range map[int64]string{0: "", 1: "example-replication-0"} {
		t.Run(fmt.Sprintf("%d keys", keys), func(t *testing.T) {
			rs, rr, objects := newSentinelFixture("10.0.1.10", "10.0.1.11", "10.0.1.12")
			_, pods := newReplicationFixture("10.0.0.10", "10.0.0.11", "10.0.0.12")
			named := sentinelMonitoringAddress(podHostname("default", "example-replication-0"))
			client := &fakeRedisClient{
				isMasterByHost:       map[string]bool{"10.0.0.10": true},
				keyCountByHost:       map[string]int64{"10.0.0.10": keys, "10.0.0.11": 500, "10.0.0.12": 500},
				sentinelMasterByHost: map[string]map[string]string{"10.0.1.10": named, "10.0.1.11": named, "10.0.1.12": named},
			}
			c := &checker{redis: client, k8s: k8sfake.NewSimpleClientset(append(objects, pods...)...)}
			master, err := c.GetSentinelElectedMaster(t.Context(), rs, rr)
			require.NoError(t, err)
			require.Equal(t, want, master.Name)
		})
	}
}

// go-redis does not end a TLS dial or a read with the context.
func TestAskAllDoesNotWaitForASilentServer(t *testing.T) {
	silent := make(chan struct{})
	defer close(silent)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	begin := time.Now()
	answers := askAll(ctx, []func(context.Context) (int, error){
		func(context.Context) (int, error) { <-silent; return 1, nil },
		func(context.Context) (int, error) { return 2, nil },
		nil,
	})
	require.Less(t, time.Since(begin), 2*time.Second)
	require.ErrorIs(t, answers[0].err, context.DeadlineExceeded)
	require.NoError(t, answers[1].err)
	require.Equal(t, 2, answers[1].value)
	require.Error(t, answers[2].err)
}

// A set with storage held no keys, the node of its master is lost and Sentinel promoted a replica. Refusing it would
// leave the set without a master, so that no client can write.
func TestEmptySetWithStorageGoesOn(t *testing.T) {
	const promoted = "master_replid:b\r\nmaster_replid2:a\r\n"
	for _, tc := range []struct {
		name     string
		wasEmpty bool                     // one look before the last one found no keys
		before   func(c *fakeRedisClient) // the last look at the healthy set, nil when the operator restarted
		now      string
		accepted bool
	}{
		{name: "the last look found no keys", before: func(*fakeRedisClient) {}, now: promoted, accepted: true},
		{name: "a master with another history", before: func(*fakeRedisClient) {}, now: "master_replid:c\r\n"},
		{name: "the last look found keys", wasEmpty: true, before: func(c *fakeRedisClient) { c.keyCountByHost = map[string]int64{backIP: 5} }, now: promoted},
		{name: "one pod was not read then", before: func(c *fakeRedisClient) {
			c.errByHost = map[string]error{otherIP: errors.New("i/o timeout")}
		}, now: promoted},
		{name: "the operator restarted", now: promoted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr, objects := newReplicationFixture(backIP, holderIP, otherIP)
			rr.Spec.Storage, rr.Status.MasterNode = &commonapi.Storage{}, backPod
			client := &fakeRedisClient{isMasterByHost: map[string]bool{backIP: true}, infoByHost: map[string]string{backIP: "master_replid:a\r\n"}}
			h := &healer{redis: client, k8s: k8sfake.NewSimpleClientset(objects...)}
			if tc.wasEmpty {
				_, err := h.RefuseEmptyMaster(t.Context(), rr, "")
				require.NoError(t, err)
			}
			if tc.before != nil {
				tc.before(client)
				_, err := h.RefuseEmptyMaster(t.Context(), rr, "")
				require.NoError(t, err)
			}
			client.keyCountByHost, client.errByHost = nil, map[string]error{backIP: errors.New("i/o timeout")}
			client.isMasterByHost = map[string]bool{holderIP: true}
			client.infoByHost = map[string]string{holderIP: tc.now}
			for range 2 {
				got, err := h.RefuseEmptyMaster(t.Context(), rr, "")
				require.NoError(t, err)
				require.Equal(t, tc.accepted, got == nil, "a refused pod must not vouch for itself at the next look")
			}
		})
	}
}

// One pod of a new set with storage cannot be scheduled. The set must start without it.
func TestNewSetWithStorageStartsWithoutAPodThatWaits(t *testing.T) {
	for _, tc := range []struct {
		name     string
		setup    func(c *fakeRedisClient, rr *rrvb2.RedisReplication, waiting *corev1.Pod)
		accepted bool
	}{
		{name: "new", accepted: true, setup: func(*fakeRedisClient, *rrvb2.RedisReplication, *corev1.Pod) {}},
		{name: "a master was recorded", setup: func(_ *fakeRedisClient, rr *rrvb2.RedisReplication, _ *corev1.Pod) {
			rr.Status.MasterNode = otherPod
		}},
		{name: "a pod that was read has data", setup: func(c *fakeRedisClient, _ *rrvb2.RedisReplication, _ *corev1.Pod) {
			c.keyCountByHost = map[string]int64{holderIP: 5}
		}},
		{name: "the pod did start: the record of the master can have been cleared", setup: func(_ *fakeRedisClient, _ *rrvb2.RedisReplication, waiting *corev1.Pod) {
			waiting.Status.Phase = corev1.PodRunning
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr, objects := newReplicationFixture(backIP, holderIP, otherIP)
			rr.Spec.Storage = &commonapi.Storage{}
			waiting := objects[3].(*corev1.Pod)
			waiting.Status = corev1.PodStatus{Phase: corev1.PodPending}
			waiting.Spec.Volumes = []corev1.Volume{{VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{}}}}
			client := &fakeRedisClient{isMasterByHost: map[string]bool{backIP: true}}
			tc.setup(client, rr, waiting)
			got, err := (&healer{redis: client, k8s: k8sfake.NewSimpleClientset(objects...)}).RefuseEmptyMaster(t.Context(), rr, "")
			require.NoError(t, err)
			require.Equal(t, tc.accepted, got == nil)
		})
	}
}

// A set that is created again with the same name does not get the history of the former one.
func TestHistoryBelongsToOneSet(t *testing.T) {
	rr, _ := newReplicationFixture(backIP)
	records := &masterRecords{}
	known, _ := records.history(rr, []PodState{{Read: true, DataState: redisservice.DataState{Master: true, Keys: 1, IDs: []string{"a"}}}})
	require.Equal(t, []string{"a"}, known)
	rr.UID = "created again"
	known, _ = records.history(rr, nil)
	require.Empty(t, known)
}
