package k8sutils

import (
	"context"
	"testing"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/go-redis/redismock/v9"
	redis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sClientFake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
)

func membersFixture(ips ...string) (*rrvb2.RedisReplication, *k8sClientFake.Clientset) {
	cr := &rrvb2.RedisReplication{
		ObjectMeta: metav1.ObjectMeta{Name: "valkey", Namespace: "default"},
		Spec:       rrvb2.RedisReplicationSpec{Size: ptr.To(int32(3))},
	}
	var objs []runtime.Object
	for i, ip := range ips {
		objs = append(objs, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "valkey-" + string(rune('0'+i)), Namespace: "default"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip},
		})
	}
	return cr, k8sClientFake.NewSimpleClientset(objs...)
}

// The payloads of a failover in progress: the old master kept only a reader that is not a pod of
// the set (it announces no port), the new master already has the real replica.
const (
	infoOnlyForeignReader = "# Replication\r\nrole:master\r\nconnected_slaves:1\r\n" +
		"slave0:ip=10.0.9.175,port=65536,state=online,offset=165416134,lag=0,io-thread=0\r\n" +
		"master_repl_offset:165416134\r\nslave_repl_offset:1\r\n"
	infoOwnReplica = "# Replication\r\nrole:master\r\nconnected_slaves:1\r\n" +
		"slave0:ip=10.0.0.11,port=6379,state=online,offset=165416200,lag=0,io-thread=0\r\n"
	infoOwnReplicaByName = "# Replication\r\nrole:master\r\nconnected_slaves:2\r\n" +
		"slave0:ip=10.0.9.175,port=0,state=online,offset=1,lag=0\r\n" +
		"slave1:ip=valkey-1.valkey-headless.default.svc.cluster.local,port=6379,state=online,offset=1,lag=0\r\n"
)

func TestGetRedisReplicationRealMasterCountsOnlyPodsOfTheSet(t *testing.T) {
	tests := []struct {
		name  string
		infos map[string]string
		want  string
	}{
		{
			name:  "a foreign reader on the old master does not outweigh the replica of the new one",
			infos: map[string]string{"valkey-0": infoOnlyForeignReader, "valkey-2": infoOwnReplica},
			want:  "valkey-2",
		},
		{
			name:  "a foreign reader alone proves no master",
			infos: map[string]string{"valkey-0": infoOnlyForeignReader, "valkey-2": masterWithoutReplicas},
			want:  "",
		},
		{
			name:  "a replica announced by hostname counts",
			infos: map[string]string{"valkey-0": infoOwnReplicaByName},
			want:  "valkey-0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cr, k8s := membersFixture("10.0.0.10", "10.0.0.11", "10.0.0.12")
			clients := map[string]*redis.Client{}
			var masters []string
			for _, pod := range []string{"valkey-0", "valkey-2"} {
				if info, ok := tt.infos[pod]; ok {
					c, m := redismock.NewClientMock()
					m.ExpectInfo("Replication").SetVal(info)
					clients[pod] = c
					masters = append(masters, pod)
				}
			}
			got := getRedisReplicationRealMaster(context.Background(), k8s, cr, masters, func(pod string) *redis.Client { return clients[pod] })
			assert.Equal(t, tt.want, got)
		})
	}
}

const masterWithoutReplicas = "# Replication\r\nrole:master\r\nconnected_slaves:0\r\n"

func TestGetRedisReplicationMembers(t *testing.T) {
	cr, k8s := membersFixture("10.0.0.10", "10.0.0.11", "10.0.0.12")
	members, err := GetRedisReplicationMembers(context.Background(), k8s, cr)
	require.NoError(t, err)
	assert.True(t, members.Complete)
	assert.Equal(t, "valkey-2", members.PodOf("10.0.0.12"))
	assert.Equal(t, "valkey-2", members.PodOf("::ffff:10.0.0.12"))
	assert.Equal(t, "valkey-1", members.PodOf("VALKEY-1.valkey-headless.default.svc.cluster.local."))
	assert.Empty(t, members.PodOf("10.0.9.175"))
	assert.Empty(t, members.PodOf(""))

	cr, k8s = membersFixture("10.0.0.10", "")
	members, err = GetRedisReplicationMembers(context.Background(), k8s, cr)
	require.NoError(t, err)
	assert.False(t, members.Complete, "a pod without an IP and a missing pod leave the view incomplete")
}
