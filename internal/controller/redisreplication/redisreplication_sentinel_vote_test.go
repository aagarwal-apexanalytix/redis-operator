package redisreplication

import (
	"context"
	"testing"

	commonapi "github.com/OT-CONTAINER-KIT/redis-operator/api/common/v1beta2"
	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	redishealer "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// sentinelAnswers maps a sentinel IP to its SENTINEL MASTER fields.
type sentinelAnswers map[string]map[string]string

func (a sentinelAnswers) Connect(info *redis.ConnectionInfo) redis.Service {
	return &sentinelAnswer{fields: a[info.Host]}
}

type sentinelAnswer struct {
	fakeSentinelInfoService
	fields map[string]string
}

func (s *sentinelAnswer) SentinelMaster(context.Context, string) (map[string]string, error) {
	return s.fields, nil
}

// These drive reconcileRedis with standalone sentinels (RedisSentinel resources). The real-master
// hook answers what connected_slaves alone suggests: the old master, which kept its reader.
func TestReconcileRedisFollowsStandaloneSentinels(t *testing.T) {
	const (
		oldMaster = "example-replication-0"
		replica   = "example-replication-1"
		newMaster = "example-replication-2"
	)
	ips := map[string]string{oldMaster: "10.0.0.10", replica: "10.0.0.11", newMaster: "10.0.0.12"}
	names := func(pod, epoch string) map[string]string {
		return map[string]string{"ip": ips[pod], "config-epoch": epoch, "flags": "master"}
	}
	tests := []struct {
		name            string
		masters, slaves []string
		sentinels       []map[string]string // nil: no RedisSentinel resource
		wantLinkTo      string              // "" when no pod may be re-pointed
		wantStatus      string              // recorded master after the status step
	}{
		{
			name:    "two masters, a reader on the old one: the master the sentinels name stays master",
			masters: []string{oldMaster, newMaster}, slaves: []string{replica},
			sentinels:  []map[string]string{names(newMaster, "7"), names(newMaster, "7"), names(newMaster, "7")},
			wantLinkTo: newMaster, wantStatus: newMaster,
		},
		{
			name:    "two masters, the sentinels disagree: nothing is changed",
			masters: []string{oldMaster, newMaster}, slaves: []string{replica},
			sentinels:  []map[string]string{names(newMaster, "8"), names(oldMaster, "7"), names(oldMaster, "7")},
			wantStatus: oldMaster,
		},
		{
			name:    "two masters, the sentinels name a pod that is not one of them: nothing is changed",
			masters: []string{oldMaster, newMaster}, slaves: []string{replica},
			sentinels:  []map[string]string{names(replica, "7"), names(replica, "7"), names(replica, "7")},
			wantStatus: oldMaster,
		},
		{
			name:    "no sentinel: as before",
			masters: []string{oldMaster, newMaster}, slaves: []string{replica},
			wantLinkTo: oldMaster, wantStatus: oldMaster,
		},
		{
			name:    "failover after the roles were read: replicas are not attached to the old master again",
			masters: []string{oldMaster}, slaves: []string{replica, newMaster},
			sentinels:  []map[string]string{names(newMaster, "8"), names(newMaster, "8"), names(newMaster, "8")},
			wantStatus: oldMaster,
		},
		{
			name:    "failover finished: the replicas are kept on the new master",
			masters: []string{newMaster}, slaves: []string{replica, oldMaster},
			sentinels:  []map[string]string{names(newMaster, "8"), names(newMaster, "8"), names(newMaster, "8")},
			wantLinkTo: newMaster, wantStatus: newMaster,
		},
		{
			name:      "first start: every pod is a master and the sentinels know none",
			masters:   []string{oldMaster, replica, newMaster},
			sentinels: []map[string]string{{}, {}, {}}, wantLinkTo: oldMaster, wantStatus: oldMaster,
		},
		{
			name:       "no master left: the pod the sentinels name is promoted, not the recorded one",
			slaves:     []string{oldMaster, replica, newMaster},
			sentinels:  []map[string]string{names(newMaster, "8"), names(newMaster, "8"), names(newMaster, "8")},
			wantLinkTo: newMaster, wantStatus: "",
		},
		{
			name:      "no master left and the sentinels disagree: nobody is promoted",
			slaves:    []string{oldMaster, replica, newMaster},
			sentinels: []map[string]string{names(newMaster, "8"), names(oldMaster, "7"), names(oldMaster, "7")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			instance := newReplicationInstanceForTest()
			instance.Status.MasterNode = oldMaster
			objs := []runtime.Object{}
			for pod, ip := range ips {
				objs = append(objs, newRunningPodForTest("default", pod, ip, nil, true))
			}
			scheme := runtime.NewScheme()
			require.NoError(t, rrvb2.AddToScheme(scheme))
			require.NoError(t, rsvb2.AddToScheme(scheme))
			builder := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).WithStatusSubresource(instance)
			answers := sentinelAnswers{}
			if tt.sentinels != nil {
				builder = builder.WithObjects(&rsvb2.RedisSentinel{
					ObjectMeta: metav1.ObjectMeta{Name: "example", Namespace: "default"},
					Spec: rsvb2.RedisSentinelSpec{Size: ptr.To(int32(3)), RedisSentinelConfig: &rsvb2.RedisSentinelConfig{
						RedisSentinelConfig: commonapi.RedisSentinelConfig{RedisReplicationName: instance.Name, MasterGroupName: "group"},
					}},
				})
				labels := map[string]string{"app": "example-sentinel"}
				objs = append(objs, &appsv1.StatefulSet{
					ObjectMeta: metav1.ObjectMeta{Name: "example-sentinel", Namespace: "default"},
					Spec:       appsv1.StatefulSetSpec{Replicas: ptr.To(int32(3)), Selector: &metav1.LabelSelector{MatchLabels: labels}},
				})
				for i, fields := range tt.sentinels {
					ip := "10.0.1.1" + string(rune('0'+i))
					objs = append(objs, newRunningPodForTest("default", "example-sentinel-"+string(rune('0'+i)), ip, labels, true))
					answers[ip] = fields
				}
			}
			crClient := builder.Build()
			k8s := fake.NewSimpleClientset(objs...)

			linkedTo := ""
			r := &Reconciler{
				Client:                   crClient,
				K8sClient:                k8s,
				Healer:                   &fakeHealer{},
				Sentinels:                &redishealer.SentinelObserver{Client: crClient, K8sClient: k8s, Redis: answers},
				RedisReplicationTopology: topologyOf(tt.masters, tt.slaves, nil),
				RedisReplicationRealMaster: func(context.Context, kubernetes.Interface, *rrvb2.RedisReplication, []string) string {
					return oldMaster
				},
				CreateRedisReplicationLink: func(_ context.Context, _ kubernetes.Interface, _ *rrvb2.RedisReplication, _ []string, master string) error {
					linkedTo = master
					return nil
				},
			}

			_, err := r.reconcileRedis(context.Background(), instance)
			require.NoError(t, err)
			assert.Equal(t, tt.wantLinkTo, linkedTo)

			_, err = r.reconcileStatus(context.Background(), instance)
			require.NoError(t, err)
			stored := &rrvb2.RedisReplication{}
			require.NoError(t, crClient.Get(context.Background(), client.ObjectKeyFromObject(instance), stored))
			assert.Equal(t, tt.wantStatus, stored.Status.MasterNode)
		})
	}
}
