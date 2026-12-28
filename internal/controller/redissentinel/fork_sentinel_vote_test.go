package redissentinel

import (
	"context"
	"fmt"
	"testing"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common"
	redischecker "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
)

type voteRedisClient map[string]map[string]string

func (c voteRedisClient) Connect(info *redis.ConnectionInfo) redis.Service {
	return voteRedisService{host: info.Host, fields: c[info.Host]}
}

// voteRedisService: pod 0, the old master, still has the replica and a reader; pod 2 is the new master.
type voteRedisService struct {
	redis.Service
	host   string
	fields map[string]string
}

func (s voteRedisService) SentinelMaster(context.Context, string) (map[string]string, error) {
	return s.fields, nil
}

func (s voteRedisService) IsMaster(context.Context) (bool, error) {
	return s.host == "10.0.0.10" || s.host == "10.0.0.12", nil
}

func (s voteRedisService) DataState(context.Context) (redis.DataState, error) {
	return redis.DataState{Master: s.host != "10.0.0.11", Keys: 1}, nil
}

func (s voteRedisService) ReplicationInfo(context.Context) (string, error) {
	if s.host == "10.0.0.10" {
		return "connected_slaves:2\r\nslave0:ip=10.0.9.175,port=65536,state=online\r\nslave1:ip=10.0.0.11,port=6379,state=online\r\n", nil
	}
	return "connected_slaves:0\r\n", nil
}

func TestReconcileSentinelDoesNotPutTheOldMasterBack(t *testing.T) {
	names := func(ip, epoch string) map[string]string {
		return map[string]string{"ip": ip, "port": "6379", "config-epoch": epoch, "flags": "master"}
	}
	tests := []struct {
		name      string
		sentinels []map[string]string
		want      []string
	}{
		{name: "agreement: the elected master", sentinels: []map[string]string{names("10.0.0.12", "7"), names("10.0.0.12", "7"), names("10.0.0.12", "7")}, want: []string{"10.0.0.12"}},
		{name: "one sentinel is stale: it is moved to the elected master", sentinels: []map[string]string{names("10.0.0.12", "7"), names("10.0.0.12", "7"), names("10.0.0.10", "6")}, want: []string{"10.0.0.12"}},
		{name: "one sentinel holds a gone pod in the newest epoch: it is moved too", sentinels: []map[string]string{names("10.0.0.99", "8"), names("10.0.0.12", "7"), names("10.0.0.12", "7")}, want: []string{"10.0.0.12"}},
		{name: "the elected pod is a replica: the master with replicas", sentinels: []map[string]string{names("10.0.0.11", "7"), names("10.0.0.11", "7"), names("10.0.0.11", "7")}, want: []string{"10.0.0.10"}},
		{name: "in the middle of a failover: no sentinel is touched", sentinels: []map[string]string{names("10.0.0.12", "8"), names("10.0.0.10", "7"), names("10.0.0.10", "7")}},
		{name: "first start: the master with replicas", sentinels: []map[string]string{nil, nil, nil}, want: []string{"10.0.0.10"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			healer := &fakeHealer{}
			r, rs := failoverInProgressSentinelReconciler(t, nil, healer)
			name := rs.Spec.RedisSentinelConfig.RedisReplicationName
			redisLabels := map[string]string{"app": name}
			sentinelLabels := common.GetRedisLabels(rs.GetStatefulSetName(), common.SetupTypeSentinel, "sentinel", nil)
			objects := []runtime.Object{&appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
				Spec:       appsv1.StatefulSetSpec{Replicas: ptr.To(int32(3)), Selector: &metav1.LabelSelector{MatchLabels: redisLabels}},
			}}
			answers := voteRedisClient{}
			for i := range 3 {
				for prefix, labels := range map[string]map[string]string{"10.0.0.1": redisLabels, "10.0.1.1": sentinelLabels} {
					pod := podWithIP(fmt.Sprintf("%s-%d", labels["app"], i), fmt.Sprintf("%s%d", prefix, i))
					pod.Labels = labels
					pod.Status.Phase = corev1.PodRunning
					pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
					objects = append(objects, &pod)
				}
				answers[fmt.Sprintf("10.0.1.1%d", i)] = tt.sentinels[i]
			}
			r.K8sClient = fake.NewSimpleClientset(objects...)
			r.Checker = redischecker.NewCheckerWithRedisClient(r.K8sClient, answers)
			_, err := r.reconcileSentinel(context.Background(), rs)
			require.NoError(t, err)
			assert.Equal(t, tt.want, healer.monitoredMasters)
		})
	}
}
