package redis

// FORK: the cases of the fork's sentinel vote, on upstream's ObserveSentinels.

import (
	"context"
	"errors"
	"testing"

	commonapi "github.com/OT-CONTAINER-KIT/redis-operator/api/common/v1beta2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
)

const (
	cacheIP0 = "10.0.0.10"
	cacheIP1 = "10.0.0.11"
	cacheIP2 = "10.0.0.12"
	goneIP   = "10.0.0.99"
)

var sentinelIPs = []string{"10.0.1.10", "10.0.1.11", "10.0.1.12"}

// The answers the operator can take from an observation.
const (
	voteWait        = "wait"        // the sentinels do not agree, nothing may be changed
	voteUnreachable = "unreachable" // nobody can be asked, and nobody names another pod
	voteNoSay       = "no say"      // the operator elects
)

// voteOf returns the pod the sentinels name, or one of the answers above.
func voteOf(obs *SentinelObservation, pods []corev1.Pod) string {
	if obs.Pending() {
		return voteWait
	}
	host := obs.ElectedHost
	if host == "" {
		host = obs.InitializingHost()
	}
	for _, pod := range pods {
		if host != "" && SentinelHostMatchesPod(host, pod.Namespace, &pod) {
			return pod.Name
		}
	}
	if host == "" && !obs.NoVoterKnowsAMaster() {
		return voteUnreachable
	}
	return voteNoSay
}

func observeVote(t *testing.T, objects []runtime.Object, client *fakeRedisClient) (*SentinelObservation, []corev1.Pod) {
	t.Helper()
	rs, _, _ := newSentinelFixture(sentinelIPs...)
	voters, err := StandaloneSentinelVoters(context.Background(), k8sfake.NewSimpleClientset(objects...), rs)
	require.NoError(t, err)
	voters.ExpectedCandidates = 3
	pods := redisCandidates(cacheIP0, cacheIP1, cacheIP2)
	obs, err := ObserveSentinels(context.Background(), client, voters, pods, false)
	require.NoError(t, err)
	return &obs, pods
}

func TestObserveSentinelVote(t *testing.T) {
	down := errors.New("connection refused")
	tests := []struct {
		name string
		says []map[string]string // one per sentinel, nil: it does not monitor the group
		errs []error
		want string
	}{
		{
			name: "all name the new master",
			says: []map[string]string{epochReport(cacheIP2, "7", "master"), epochReport(cacheIP2, "7", "master"), epochReport(cacheIP2, "7", "master")},
			want: "redis-2",
		},
		{
			name: "a hostname is recognised",
			says: []map[string]string{
				epochReport("redis-2.redis-headless.default.svc.cluster.local", "0", "master"),
				epochReport(cacheIP2, "0", "master"),
				epochReport(cacheIP0, "0", "master"),
			},
			want: "redis-2",
		},
		{
			name: "right after a failover the older epoch has the majority and must not win",
			says: []map[string]string{epochReport(cacheIP2, "8", "master"), epochReport(cacheIP0, "7", "master"), epochReport(cacheIP0, "7", "master")},
			want: voteWait,
		},
		{
			name: "every sentinel names another pod",
			says: []map[string]string{epochReport(cacheIP0, "7", "master"), epochReport(cacheIP1, "7", "master"), epochReport(cacheIP2, "7", "master")},
			want: voteWait,
		},
		{
			name: "one against one, the third is down",
			says: []map[string]string{epochReport(cacheIP0, "7", "master"), epochReport(cacheIP2, "7", "master"), nil},
			errs: []error{nil, nil, down},
			want: voteWait,
		},
		{
			name: "a failover is running",
			says: []map[string]string{epochReport(cacheIP0, "7", "master,failover_in_progress"), epochReport(cacheIP0, "7", "master"), epochReport(cacheIP0, "7", "master")},
			want: voteWait,
		},
		{
			name: "two of three still are a majority",
			says: []map[string]string{epochReport(cacheIP2, "7", "master"), epochReport(cacheIP2, "7", "master"), nil},
			errs: []error{nil, nil, down},
			want: "redis-2",
		},
		{
			name: "one answer is no majority",
			says: []map[string]string{epochReport(cacheIP2, "7", "master"), nil, nil},
			errs: []error{nil, down, down},
			want: voteWait,
		},
		{
			name: "nobody can be asked",
			says: []map[string]string{nil, nil, nil},
			errs: []error{down, down, down},
			want: voteUnreachable,
		},
		{
			name: "first start: nobody monitors a master",
			says: []map[string]string{nil, epochReport("0.0.0.0", "0", "master"), nil},
			want: voteNoSay,
		},
		{
			name: "all hold the address of a pod that is gone",
			says: []map[string]string{epochReport(goneIP, "7", "master"), epochReport(goneIP, "7", "master"), epochReport(goneIP, "7", "master")},
			want: voteNoSay,
		},
		{
			name: "restarted sentinels abstain, the one that knows the master decides",
			says: []map[string]string{epochReport(cacheIP2, "7", "master"), nil, nil},
			want: "redis-2",
		},
		{
			// Before the merge with upstream the operator waited here, without an end.
			name: "a newer epoch names a pod that is gone, the older one is not trusted",
			says: []map[string]string{epochReport(cacheIP2, "6", "master"), epochReport(goneIP, "7", "master"), epochReport(goneIP, "7", "master")},
			want: voteNoSay,
		},
		{
			name: "one holds the address of a gone pod in the newest epoch, the others name the same pod",
			says: []map[string]string{epochReport(goneIP, "8", "master"), epochReport(cacheIP2, "7", "master"), epochReport(cacheIP2, "7", "master")},
			want: "redis-2",
		},
		{
			name: "a retired vote does not hide that the others disagree",
			says: []map[string]string{epochReport(goneIP, "8", "master"), epochReport(cacheIP1, "7", "master"), epochReport(cacheIP2, "7", "master")},
			want: voteWait,
		},
		{
			name: "a retired vote is not dropped while a sentinel cannot be asked",
			says: []map[string]string{epochReport(goneIP, "8", "master"), epochReport(cacheIP2, "7", "master"), nil},
			errs: []error{nil, nil, down},
			want: voteWait,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, objects := newSentinelFixture(sentinelIPs...)
			for _, obj := range objects[1:] {
				// Not ready on purpose: a sentinel held out of readiness must still be asked.
				obj.(*corev1.Pod).Status.Conditions[0].Status = corev1.ConditionFalse
			}
			client := &fakeRedisClient{sentinelMasterByHost: map[string]map[string]string{}, errByHost: map[string]error{}}
			for i, ip := range sentinelIPs {
				client.sentinelMasterByHost[ip] = tt.says[i]
				if tt.errs != nil && tt.errs[i] != nil {
					client.errByHost[ip] = tt.errs[i]
				}
			}
			obs, pods := observeVote(t, objects, client)
			assert.Equal(t, tt.want, voteOf(obs, pods))
		})
	}
}

// After an outage of all pods the statefulset holds back the second sentinel until the first is ready,
// and the first is ready only once there is a master. Waiting for a majority here would never end.
func TestObserveOnlyTheFirstSentinelIsBack(t *testing.T) {
	_, _, objects := newSentinelFixture(sentinelIPs...)
	firstOnly := objects[:2]
	placeholder := &fakeRedisClient{sentinelMasterByHost: map[string]map[string]string{sentinelIPs[0]: epochReport("0.0.0.0", "0", "master")}}

	obs, pods := observeVote(t, firstOnly, placeholder)
	assert.Equal(t, voteNoSay, voteOf(obs, pods), "it names nobody and no other sentinel runs")

	obs, pods = observeVote(t, objects[:1], &fakeRedisClient{})
	assert.Equal(t, voteNoSay, voteOf(obs, pods), "no sentinel runs")

	starting := objects[2].DeepCopyObject().(*corev1.Pod)
	starting.Status.Phase, starting.Status.PodIP = corev1.PodPending, ""
	obs, pods = observeVote(t, append(firstOnly[:2:2], starting), placeholder)
	assert.Equal(t, voteNoSay, voteOf(obs, pods), "the second one has not started")

	knows := &fakeRedisClient{sentinelMasterByHost: map[string]map[string]string{sentinelIPs[0]: epochReport(cacheIP2, "7", "master")}}
	obs, pods = observeVote(t, firstOnly, knows)
	assert.Equal(t, voteWait, voteOf(obs, pods), "one sentinel that names a pod is no majority")

	leaving := objects[3].DeepCopyObject().(*corev1.Pod)
	leaving.DeletionTimestamp = ptr.To(metav1.Now())
	leaving.Finalizers = []string{"test/keep"}
	obs, pods = observeVote(t, append(firstOnly[:2:2], leaving), &fakeRedisClient{})
	assert.Equal(t, voteUnreachable, voteOf(obs, pods), "a sentinel that is stopping may still know the master")
}

func TestObserveWithoutSentinels(t *testing.T) {
	client := &fakeRedisClient{}
	obs, pods := observeVote(t, nil, client)
	assert.Equal(t, voteNoSay, voteOf(obs, pods), "first start: no sentinel statefulset yet")

	_, _, objects := newSentinelFixture(sentinelIPs...)
	objects[0].(*appsv1.StatefulSet).Spec.Replicas = ptr.To(int32(0))
	obs, pods = observeVote(t, objects[:1], client)
	assert.Equal(t, voteNoSay, voteOf(obs, pods), "sentinels scaled to zero")
	assert.Empty(t, client.connectHosts)
}

func TestGetMasterFromReplication(t *testing.T) {
	const foreignReader = "role:master\r\nconnected_slaves:1\r\nslave0:ip=10.0.9.175,port=65536,state=online\r\n"
	const ownReplica = "role:master\r\nconnected_slaves:1\r\nslave0:ip=" + cacheIP1 + ",port=6379,state=online\r\n"
	for _, tt := range []struct {
		name  string
		infos map[string]string
		want  string
	}{
		{name: "the master with a pod of the set attached", infos: map[string]string{cacheIP0: foreignReader, cacheIP2: ownReplica}, want: "example-replication-2"},
		{name: "a foreign reader identifies no master", infos: map[string]string{cacheIP0: foreignReader}, want: ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rr, objects := newReplicationFixture(cacheIP0, cacheIP1, cacheIP2)
			c := &checker{k8s: k8sfake.NewSimpleClientset(objects...), redis: &fakeRedisClient{
				isMasterByHost: map[string]bool{cacheIP0: true, cacheIP2: true},
				infoByHost:     tt.infos,
			}}
			pod, err := c.GetMasterFromReplication(context.Background(), rr)
			require.NoError(t, err)
			assert.Equal(t, tt.want, pod.Name)
		})
	}
}

// TestSentinelHealerDialsUnreadyTLSSentinelByIP pins that every sentinel command reaches a sentinel that
// is Running but NOT Ready, with TLS on. The readiness probe keeps a placeholder sentinel unready until
// SENTINEL MONITOR runs, and cluster DNS does not publish the name of an unready pod.
func TestSentinelHealerDialsUnreadyTLSSentinelByIP(t *testing.T) {
	rs, rr, objects := newSentinelFixture("10.0.1.20")
	objects[1].(*corev1.Pod).Status.Conditions[0].Status = corev1.ConditionFalse
	rs.Spec.TLS = &commonapi.TLSConfig{Secret: corev1.SecretVolumeSource{SecretName: "tls"}}
	rs.Spec.RedisSentinelConfig.DownAfterMilliseconds = "5000"
	objects = append(objects, sentinelTLSSecret(t, rs.Namespace))
	master := redisCandidates("10.0.0.5")[0]
	for name, call := range map[string]func(h *healer) error{
		"SentinelMonitor": func(h *healer) error { return h.SentinelMonitor(context.Background(), rs, master) },
		"SentinelSet":     func(h *healer) error { return h.SentinelSet(context.Background(), rs, "10.0.0.5") },
		"SentinelReset":   func(h *healer) error { return h.SentinelReset(context.Background(), rs, rr) },
	} {
		t.Run(name, func(t *testing.T) {
			client := &fakeRedisClient{}
			require.NoError(t, call(&healer{k8s: k8sfake.NewSimpleClientset(objects...), redis: client}))
			require.NotEmpty(t, client.connectHosts)
			for _, host := range client.connectHosts {
				assert.Equal(t, "10.0.1.20", host, "the DNS name of an unready sentinel does not resolve")
			}
		})
	}
}

// An empty master once became the address "..<namespace>.svc.<domain>", which Sentinel refuses.
func TestSentinelMonitorAddress(t *testing.T) {
	named := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "valkey-1"}}
	withIP := named
	withIP.Status.PodIP = "10.0.0.13"
	for _, tt := range []struct {
		name, resolveHostnames, want string
		master                       corev1.Pod
	}{
		{name: "no master", resolveHostnames: "yes"},
		{name: "no master, by IP", resolveHostnames: "no"},
		{name: "a master is named by its FQDN", resolveHostnames: "yes", master: named, want: "valkey-1.valkey-headless.cache.svc.cluster.local"},
		{name: "a master is named by its IP without hostnames", resolveHostnames: "no", master: withIP, want: "10.0.0.13"},
		{name: "a master without an IP has no address without hostnames", resolveHostnames: "no", master: named},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, SentinelMasterConnection("cache", &tt.master, tt.resolveHostnames).Host)
		})
	}
}
