package redis

import (
	"context"
	"errors"
	"testing"

	commonapi "github.com/OT-CONTAINER-KIT/redis-operator/api/common/v1beta2"
	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const (
	cacheIP0 = "10.0.0.10"
	cacheIP1 = "10.0.0.11"
	cacheIP2 = "10.0.0.12"
	goneIP   = "10.0.0.99"
)

var sentinelIPs = []string{"10.0.1.10", "10.0.1.11", "10.0.1.12"}

func says(ip, epoch, flags string) map[string]string {
	return map[string]string{"ip": ip, "port": "6379", "config-epoch": epoch, "flags": flags}
}

func voteFixture() (*rrvb2.RedisReplication, *rsvb2.RedisSentinel, []runtime.Object) {
	rr := &rrvb2.RedisReplication{
		ObjectMeta: metav1.ObjectMeta{Name: "valkey", Namespace: "default"},
		Spec:       rrvb2.RedisReplicationSpec{Size: ptr.To(int32(3))},
	}
	rs := &rsvb2.RedisSentinel{
		ObjectMeta: metav1.ObjectMeta{Name: "valkey", Namespace: "default"},
		Spec: rsvb2.RedisSentinelSpec{
			Size: ptr.To(int32(3)),
			RedisSentinelConfig: &rsvb2.RedisSentinelConfig{
				RedisSentinelConfig: commonapi.RedisSentinelConfig{RedisReplicationName: "valkey", MasterGroupName: "group"},
			},
		},
	}
	labels := map[string]string{"app": "valkey-sentinel"}
	objs := []runtime.Object{&appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "valkey-sentinel", Namespace: "default"},
		Spec:       appsv1.StatefulSetSpec{Replicas: ptr.To(int32(3)), Selector: &metav1.LabelSelector{MatchLabels: labels}},
	}}
	for i, ip := range []string{cacheIP0, cacheIP1, cacheIP2} {
		objs = append(objs, newLabeledRedisPod("valkey-"+string(rune('0'+i)), nil, ip, corev1.PodRunning, true))
	}
	for i, ip := range sentinelIPs {
		// Not ready on purpose: a sentinel held out of readiness must still be asked.
		objs = append(objs, newLabeledRedisPod("valkey-sentinel-"+string(rune('0'+i)), labels, ip, corev1.PodRunning, false))
	}
	for _, obj := range objs {
		obj.(metav1.Object).SetNamespace("default")
	}
	return rr, rs, objs
}

func observerFor(t *testing.T, redisClient *fakeRedisClient, objs []runtime.Object, sentinels ...client.Object) *SentinelObserver {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, rsvb2.AddToScheme(scheme))
	return &SentinelObserver{
		Client:    clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(sentinels...).Build(),
		K8sClient: k8sfake.NewSimpleClientset(objs...),
		Redis:     redisClient,
	}
}

func TestObserveSentinelVote(t *testing.T) {
	down := errors.New("connection refused")
	wait := SentinelVote{Undecided: true, Contested: true}
	tests := []struct {
		name string
		says []map[string]string // one per sentinel, nil: it does not monitor the group
		errs []error
		want SentinelVote
	}{
		{
			name: "all name the new master",
			says: []map[string]string{says(cacheIP2, "7", "master"), says(cacheIP2, "7", "master"), says(cacheIP2, "7", "master")},
			want: SentinelVote{Master: "valkey-2"},
		},
		{
			name: "a hostname is recognised",
			says: []map[string]string{
				says("valkey-2.valkey-headless.default.svc.cluster.local", "0", "master"),
				says(cacheIP2, "0", "master"),
				says(cacheIP0, "0", "master"),
			},
			want: SentinelVote{Master: "valkey-2"},
		},
		{
			name: "right after a failover the older epoch has the majority and must not win",
			says: []map[string]string{says(cacheIP2, "8", "master"), says(cacheIP0, "7", "master"), says(cacheIP0, "7", "master")},
			want: wait,
		},
		{
			name: "every sentinel names another pod",
			says: []map[string]string{says(cacheIP0, "7", "master"), says(cacheIP1, "7", "master"), says(cacheIP2, "7", "master")},
			want: wait,
		},
		{
			name: "one against one, the third is down",
			says: []map[string]string{says(cacheIP0, "7", "master"), says(cacheIP2, "7", "master"), nil},
			errs: []error{nil, nil, down},
			want: wait,
		},
		{
			name: "a failover is running",
			says: []map[string]string{says(cacheIP0, "7", "master,failover_in_progress"), says(cacheIP0, "7", "master"), says(cacheIP0, "7", "master")},
			want: wait,
		},
		{
			name: "two of three still are a majority",
			says: []map[string]string{says(cacheIP2, "7", "master"), says(cacheIP2, "7", "master"), nil},
			errs: []error{nil, nil, down},
			want: SentinelVote{Master: "valkey-2"},
		},
		{
			name: "one answer is no majority",
			says: []map[string]string{says(cacheIP2, "7", "master"), nil, nil},
			errs: []error{nil, down, down},
			want: wait,
		},
		{
			name: "nobody can be asked",
			says: []map[string]string{nil, nil, nil},
			errs: []error{down, down, down},
			want: SentinelVote{Undecided: true},
		},
		{
			name: "first start: nobody monitors a master",
			says: []map[string]string{nil, says("0.0.0.0", "0", "master"), nil},
			want: SentinelVote{},
		},
		{
			name: "all hold the address of a pod that is gone",
			says: []map[string]string{says(goneIP, "7", "master"), says(goneIP, "7", "master"), says(goneIP, "7", "master")},
			want: SentinelVote{},
		},
		{
			name: "restarted sentinels abstain, the one that knows the master decides",
			says: []map[string]string{says(cacheIP2, "7", "master"), nil, nil},
			want: SentinelVote{Master: "valkey-2"},
		},
		{
			name: "a newer epoch names a pod that is gone, the older one is not trusted",
			says: []map[string]string{says(cacheIP2, "6", "master"), says(goneIP, "7", "master"), says(goneIP, "7", "master")},
			want: wait,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rr, rs, objs := voteFixture()
			fake := &fakeRedisClient{sentinelByHost: map[string]map[string]string{}, errByHost: map[string]error{}}
			for i, ip := range sentinelIPs {
				fake.sentinelByHost[ip] = tt.says[i]
				if tt.errs != nil && tt.errs[i] != nil {
					fake.errByHost[ip] = tt.errs[i]
				}
			}
			vote, err := observerFor(t, fake, objs, rs).Observe(context.Background(), rr)
			require.NoError(t, err)
			assert.Equal(t, tt.want, vote)
		})
	}
}

// After an outage of all pods the statefulset holds back the second sentinel until the first is ready,
// and the first is ready only once there is a master. Waiting for a majority here would never end.
func TestObserveOnlyTheFirstSentinelIsBack(t *testing.T) {
	rr, rs, objs := voteFixture()
	sentinel0 := sentinelIPs[0]
	firstOnly := objs[:len(objs)-2]

	redisClient := &fakeRedisClient{sentinelByHost: map[string]map[string]string{sentinel0: says("0.0.0.0", "0", "master")}}
	vote, err := observerFor(t, redisClient, firstOnly, rs).Observe(context.Background(), rr)
	require.NoError(t, err)
	assert.Equal(t, SentinelVote{}, vote, "it names nobody and no other sentinel runs")

	vote, err = observerFor(t, &fakeRedisClient{}, objs[:len(objs)-3], rs).Observe(context.Background(), rr)
	require.NoError(t, err)
	assert.Equal(t, SentinelVote{}, vote, "no sentinel runs")

	redisClient = &fakeRedisClient{sentinelByHost: map[string]map[string]string{sentinel0: says(cacheIP2, "7", "master")}}
	vote, err = observerFor(t, redisClient, firstOnly, rs).Observe(context.Background(), rr)
	require.NoError(t, err)
	assert.Equal(t, SentinelVote{Undecided: true, Contested: true}, vote, "one sentinel that names a pod is no majority")

	leaving := objs[len(objs)-1].(*corev1.Pod)
	leaving.DeletionTimestamp = ptr.To(metav1.Now())
	leaving.Finalizers = []string{"test/keep"}
	redisClient = &fakeRedisClient{sentinelByHost: map[string]map[string]string{sentinel0: nil}}
	vote, err = observerFor(t, redisClient, append(firstOnly[:len(firstOnly):len(firstOnly)], leaving), rs).Observe(context.Background(), rr)
	require.NoError(t, err)
	assert.Equal(t, SentinelVote{Undecided: true}, vote, "a sentinel that is stopping may still know the master")
}

func TestObserveWithoutSentinels(t *testing.T) {
	rr, rs, objs := voteFixture()
	redisClient := &fakeRedisClient{}

	var none *SentinelObserver
	vote, err := none.Observe(context.Background(), rr)
	require.NoError(t, err)
	assert.Equal(t, SentinelVote{}, vote)

	vote, err = observerFor(t, redisClient, objs).Observe(context.Background(), rr)
	require.NoError(t, err)
	assert.Equal(t, SentinelVote{}, vote, "no RedisSentinel resource")

	other := rs.DeepCopy()
	other.Spec.RedisSentinelConfig.RedisReplicationName = "another"
	vote, err = observerFor(t, redisClient, objs, other).Observe(context.Background(), rr)
	require.NoError(t, err)
	assert.Equal(t, SentinelVote{}, vote, "a RedisSentinel of another replication")

	vote, err = observerFor(t, redisClient, objs[1:], rs).Observe(context.Background(), rr)
	require.NoError(t, err)
	assert.Equal(t, SentinelVote{}, vote, "first start: no sentinel statefulset yet")

	objs[0].(*appsv1.StatefulSet).Spec.Replicas = ptr.To(int32(0))
	vote, err = observerFor(t, redisClient, objs, rs).Observe(context.Background(), rr)
	require.NoError(t, err)
	assert.Equal(t, SentinelVote{}, vote, "sentinels scaled to zero")
	assert.Empty(t, redisClient.connectHosts)
}

func TestSentinelVoteAllowsOnly(t *testing.T) {
	assert.True(t, SentinelVote{}.AllowsOnly("a"))
	assert.True(t, SentinelVote{Master: "a"}.AllowsOnly("a"))
	assert.False(t, SentinelVote{Master: "b"}.AllowsOnly("a"))
	assert.False(t, SentinelVote{Undecided: true, Contested: true}.AllowsOnly("a"))
	assert.True(t, SentinelVote{Undecided: true}.AllowsOnly("a"), "unreachable sentinels do not dispute a single master")
}

func TestGetMasterFromReplication(t *testing.T) {
	const foreignReader = "role:master\r\nconnected_slaves:1\r\nslave0:ip=10.0.9.175,port=65536,state=online\r\n"
	const ownReplica = "role:master\r\nconnected_slaves:1\r\nslave0:ip=" + cacheIP1 + ",port=6379,state=online\r\n"
	labels := map[string]string{"app": "valkey"}
	tests := []struct {
		name    string
		elected string
		infos   map[string]string
		want    string
	}{
		{name: "the master with a pod of the set attached", infos: map[string]string{cacheIP0: foreignReader, cacheIP2: ownReplica}, want: "valkey-2"},
		{name: "a foreign reader identifies no master", infos: map[string]string{cacheIP0: foreignReader}, want: ""},
		{name: "the elected master wins although the old one still has the replica", elected: "valkey-2", infos: map[string]string{cacheIP0: ownReplica}, want: "valkey-2"},
		{name: "an elected pod that is no master yields none", elected: "valkey-1", infos: map[string]string{cacheIP0: ownReplica}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rr, _, _ := voteFixture()
			objs := []runtime.Object{&appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{Name: "valkey", Namespace: "default"},
				Spec:       appsv1.StatefulSetSpec{Replicas: ptr.To(int32(3)), Selector: &metav1.LabelSelector{MatchLabels: labels}},
			}}
			for i, ip := range []string{cacheIP0, cacheIP1, cacheIP2} {
				pod := newLabeledRedisPod("valkey-"+string(rune('0'+i)), labels, ip, corev1.PodRunning, true)
				pod.Namespace = "default"
				objs = append(objs, pod)
			}
			c := &checker{k8s: k8sfake.NewSimpleClientset(objs...), redis: &fakeRedisClient{
				isMasterByHost: map[string]bool{cacheIP0: true, cacheIP2: true},
				infoByHost:     tt.infos,
			}}
			pod, err := c.GetMasterFromReplication(context.Background(), rr, tt.elected)
			require.NoError(t, err)
			assert.Equal(t, tt.want, pod.Name)
		})
	}
}
