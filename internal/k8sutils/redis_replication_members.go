package k8sutils

import (
	"context"
	"net/netip"
	"strconv"
	"strings"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// RedisReplicationMembers maps every address of the pods of one RedisReplication to the pod name.
type RedisReplicationMembers struct {
	podByAddress map[string]string
	// Complete is false while a pod of the set is missing or has no IP. An address that is not
	// found may then still belong to the set.
	Complete bool
}

func GetRedisReplicationMembers(ctx context.Context, client kubernetes.Interface, cr *rrvb2.RedisReplication) (RedisReplicationMembers, error) {
	members := RedisReplicationMembers{podByAddress: map[string]string{}, Complete: true}
	for i := 0; i < int(cr.Spec.GetReplicationCounts("replication")); i++ {
		name := cr.GetStatefulSetName() + "-" + strconv.Itoa(i)
		pod, err := client.CoreV1().Pods(cr.Namespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			members.Complete = false
			continue
		}
		if err != nil {
			return RedisReplicationMembers{}, err
		}
		if pod.Status.PodIP == "" {
			members.Complete = false
		}
		members.add(cr, pod)
	}
	return members, nil
}

// RedisReplicationMembersOf builds the members from pods that were read before.
func RedisReplicationMembersOf(cr *rrvb2.RedisReplication, pods []corev1.Pod) RedisReplicationMembers {
	members := RedisReplicationMembers{podByAddress: map[string]string{}, Complete: len(pods) >= int(cr.Spec.GetReplicationCounts("replication"))}
	for i := range pods {
		members.Complete = members.Complete && pods[i].Status.PodIP != ""
		members.add(cr, &pods[i])
	}
	return members
}

func (m RedisReplicationMembers) add(cr *rrvb2.RedisReplication, pod *corev1.Pod) {
	hostname := getRedisReplicationHostname(RedisDetails{PodName: pod.Name, Namespace: cr.Namespace}, cr)
	addresses := []string{hostname, pod.Status.PodIP}
	for _, ip := range pod.Status.PodIPs {
		addresses = append(addresses, ip.IP)
	}
	for _, address := range addresses {
		if address != "" {
			m.podByAddress[normalizeHost(address)] = pod.Name
		}
	}
}

// PodOf returns the pod that owns host, or "" when no pod of the set does.
func (m RedisReplicationMembers) PodOf(host string) string {
	return m.podByAddress[normalizeHost(host)]
}

// CountReplicas counts the replicas of an INFO replication payload that are pods of the set.
//
// connected_slaves counts every client that sent PSYNC, so a change-stream reader that is not part
// of the set looks like a replica there. Such a reader follows the old master through a failover,
// and trusting the raw number made the operator demote the new master in favour of the old one.
func (m RedisReplicationMembers) CountReplicas(info string) int {
	count := 0
	for _, host := range redis.AttachedReplicaHosts(info) {
		if m.PodOf(host) != "" {
			count++
		}
	}
	return count
}

func normalizeHost(host string) string {
	host = strings.TrimSuffix(strings.Trim(host, "[]"), ".")
	if addr, err := netip.ParseAddr(host); err == nil {
		return addr.Unmap().String()
	}
	return strings.ToLower(host)
}
