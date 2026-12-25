package redissentinel

import (
	"context"
	"testing"

	commonapi "github.com/OT-CONTAINER-KIT/redis-operator/api/common/v1beta2"
	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type voteRedisClient map[string]map[string]string

func (c voteRedisClient) Connect(info *redisservice.ConnectionInfo) redisservice.Service {
	return voteRedisService{fields: c[info.Host]}
}

type voteRedisService struct {
	redisservice.Service
	fields map[string]string
}

func (s voteRedisService) SentinelMaster(context.Context, string) (map[string]string, error) {
	return s.fields, nil
}

// voteChecker answers what connected_slaves alone suggests, the old master, unless it is told who was elected.
type voteChecker struct {
	redis.Checker
	pods map[string]corev1.Pod
}

func (c voteChecker) GetMasterFromReplication(_ context.Context, _ *rrvb2.RedisReplication, elected string) (corev1.Pod, error) {
	if elected == "" {
		elected = "valkey-0"
	}
	return c.pods[elected], nil
}

type voteHealer struct {
	redis.Healer
	monitored []string
}

func (h *voteHealer) SentinelMonitor(_ context.Context, _ *rsvb2.RedisSentinel, master string) error {
	h.monitored = append(h.monitored, master)
	return nil
}

func (h *voteHealer) SentinelSet(context.Context, *rsvb2.RedisSentinel, string) error { return nil }

func (h *voteHealer) SentinelReset(context.Context, *rsvb2.RedisSentinel) error { return nil }

func TestReconcileSentinelDoesNotPutTheOldMasterBack(t *testing.T) {
	names := func(ip, epoch string) map[string]string {
		return map[string]string{"ip": ip, "config-epoch": epoch, "flags": "master"}
	}
	tests := []struct {
		name      string
		sentinels []map[string]string
		want      []string
	}{
		{name: "agreement: the elected master", sentinels: []map[string]string{names("10.0.0.12", "7"), names("10.0.0.12", "7"), names("10.0.0.12", "7")}, want: []string{"10.0.0.12"}},
		{name: "one sentinel is stale: it is moved to the elected master", sentinels: []map[string]string{names("10.0.0.12", "7"), names("10.0.0.12", "7"), names("10.0.0.10", "6")}, want: []string{"10.0.0.12"}},
		{name: "in the middle of a failover: no sentinel is touched", sentinels: []map[string]string{names("10.0.0.12", "8"), names("10.0.0.10", "7"), names("10.0.0.10", "7")}},
		{name: "first start: as before", sentinels: []map[string]string{nil, nil, nil}, want: []string{"10.0.0.10"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			scheme := runtime.NewScheme()
			require.NoError(t, rrvb2.AddToScheme(scheme))
			require.NoError(t, rsvb2.AddToScheme(scheme))
			rr := &rrvb2.RedisReplication{
				ObjectMeta: metav1.ObjectMeta{Name: "valkey", Namespace: "default"},
				Spec:       rrvb2.RedisReplicationSpec{Size: ptr.To(int32(3))},
			}
			rs := &rsvb2.RedisSentinel{
				ObjectMeta: metav1.ObjectMeta{Name: "valkey", Namespace: "default", UID: "valkey-sentinel"},
				Spec: rsvb2.RedisSentinelSpec{Size: ptr.To(int32(3)), RedisSentinelConfig: &rsvb2.RedisSentinelConfig{
					RedisSentinelConfig: commonapi.RedisSentinelConfig{RedisReplicationName: "valkey", MasterGroupName: "group"},
				}},
			}
			crClient := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(rr, rs).Build()
			k8s := fake.NewSimpleClientset()
			pods := map[string]corev1.Pod{}
			answers := voteRedisClient{}
			for i := range 3 {
				n := string(rune('0' + i))
				pod := corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "valkey-" + n, Namespace: "default"},
					Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1" + n},
				}
				pods[pod.Name] = pod
				_, err := k8s.CoreV1().Pods("default").Create(ctx, &pod, metav1.CreateOptions{})
				require.NoError(t, err)
				answers["10.0.1.1"+n] = tt.sentinels[i]
			}
			healer := &voteHealer{}
			r := &RedisSentinelReconciler{
				Client: crClient, K8sClient: k8s, Checker: voteChecker{pods: pods}, Healer: healer,
			}
			// The first pass creates the statefulset; its labels are what the sentinel pods must carry.
			_, err := r.reconcileSentinel(ctx, rs)
			require.NoError(t, err)
			sts, err := k8s.AppsV1().StatefulSets("default").Get(ctx, rs.GetStatefulSetName(), metav1.GetOptions{})
			require.NoError(t, err)
			for i := range 3 {
				n := string(rune('0' + i))
				_, err := k8s.CoreV1().Pods("default").Create(ctx, &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: sts.Name + "-" + n, Namespace: "default", Labels: sts.Spec.Selector.MatchLabels},
					Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.1.1" + n},
				}, metav1.CreateOptions{})
				require.NoError(t, err)
			}
			healer.monitored = nil
			r.Sentinels = &redis.SentinelObserver{Client: crClient, K8sClient: k8s, Redis: answers}

			_, err = r.reconcileSentinel(ctx, rs)
			require.NoError(t, err)
			assert.Equal(t, tt.want, healer.monitored)
		})
	}
}
