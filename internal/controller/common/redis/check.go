package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"

	commonapi "github.com/OT-CONTAINER-KIT/redis-operator/api/common/v1beta2"
	rcvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/rediscluster/v1beta2"
	rr "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/k8sutils"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

type Checker interface {
	// GetMasterFromReplication returns the master pod, or an empty pod when it cannot be identified.
	// A named elected pod, the choice of the sentinels, is returned if it is a master; no other is then.
	GetMasterFromReplication(ctx context.Context, rr *rr.RedisReplication, elected string) (corev1.Pod, error)
	GetPassword(ctx context.Context, ns string, secret *commonapi.ExistingPasswordSecret) (string, error)
	CheckClusterSlotsAssigned(ctx context.Context, cr *rcvb2.RedisCluster) (bool, error)
	// CheckSentinelQuorum checks if enough sentinel pods are ready to meet quorum requirements.
	// Returns (true, readyCount, nil) if quorum is met, (false, readyCount, nil) if not enough sentinels are ready.
	CheckSentinelQuorum(ctx context.Context, namespace, stsName string, requiredQuorum int) (bool, int, error)
}

type checker struct {
	redis redis.Client
	k8s   kubernetes.Interface
}

func NewChecker(clientset kubernetes.Interface) Checker {
	return &checker{
		k8s:   clientset,
		redis: redis.NewClient(),
	}
}

func (c *checker) GetPassword(ctx context.Context, ns string, secret *commonapi.ExistingPasswordSecret) (string, error) {
	if secret == nil {
		return "", nil
	}
	secretName, err := c.k8s.CoreV1().Secrets(ns).Get(ctx, *secret.Name, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	for key, value := range secretName.Data {
		if key == *secret.Key {
			return strings.TrimSpace(string(value)), nil
		}
	}
	return "", errors.New("secret key not found")
}

func (c *checker) GetMasterFromReplication(ctx context.Context, rr *rr.RedisReplication, elected string) (corev1.Pod, error) {
	sts, err := c.k8s.AppsV1().StatefulSets(rr.Namespace).Get(ctx, rr.GetStatefulSetName(), metav1.GetOptions{})
	if err != nil {
		return corev1.Pod{}, err
	}

	var labels []string
	for k, v := range sts.Spec.Selector.MatchLabels {
		labels = append(labels, fmt.Sprintf("%s=%s", k, v))
	}
	pods, err := c.k8s.CoreV1().Pods(rr.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: strings.Join(labels, ","),
	})
	if err != nil {
		return corev1.Pod{}, err
	}

	password, err := c.GetPassword(ctx, rr.Namespace, rr.Spec.KubernetesConfig.ExistingPasswordSecret)
	if err != nil {
		return corev1.Pod{}, err
	}

	var masterPods []corev1.Pod
	for _, pod := range pods.Items {
		connInfo := createConnectionInfo(ctx, pod, password, rr.Spec.TLS, c.k8s, rr.Namespace, "6379")
		isMaster, err := c.redis.Connect(connInfo).IsMaster(ctx)
		if err != nil {
			return corev1.Pod{}, err
		}
		if isMaster {
			masterPods = append(masterPods, pod)
		}
	}

	if elected != "" {
		for _, pod := range masterPods {
			if pod.Name == elected {
				return pod, nil
			}
		}
		return corev1.Pod{}, nil
	}

	members, err := k8sutils.GetRedisReplicationMembers(ctx, c.k8s, rr)
	if err != nil {
		return corev1.Pod{}, err
	}
	var realMasterPod corev1.Pod
	for _, pod := range masterPods {
		connInfo := createConnectionInfo(ctx, pod, password, rr.Spec.TLS, c.k8s, rr.Namespace, "6379")
		info, err := c.redis.Connect(connInfo).ReplicationInfo(ctx)
		if err != nil {
			continue
		}
		if members.CountReplicas(info) != 0 {
			realMasterPod = pod
			break
		} else {
			replicaNum := *sts.Spec.Replicas
			if replicaNum == 1 {
				realMasterPod = pod
				break
			}
		}
	}
	return realMasterPod, nil
}

// CheckClusterSlotsAssigned verifies if all Redis cluster slots (16384 total) are properly assigned
func (c *checker) CheckClusterSlotsAssigned(ctx context.Context, cr *rcvb2.RedisCluster) (bool, error) {
	leaderPodName := cr.Name + "-leader-0"
	pod, err := c.k8s.CoreV1().Pods(cr.Namespace).Get(ctx, leaderPodName, metav1.GetOptions{})
	if err != nil {
		return false, err
	}

	password, err := c.GetPassword(ctx, cr.Namespace, cr.Spec.KubernetesConfig.ExistingPasswordSecret)
	if err != nil {
		return false, err
	}

	connInfo := createConnectionInfo(ctx, *pod, password, cr.Spec.TLS, c.k8s, cr.Namespace, "6379")

	clusterStatus, err := c.redis.Connect(connInfo).GetClusterInfo(ctx)
	if err != nil {
		return false, err
	}

	allAssigned := clusterStatus.SlotsAssigned == 16384

	return allAssigned, nil
}

// CheckSentinelQuorum checks if enough sentinel pods are ready to meet quorum requirements.
// It counts pods that are Running and Ready (all containers ready).
// Returns (true, readyCount, nil) if quorum is met, (false, readyCount, nil) if not.
func (c *checker) CheckSentinelQuorum(ctx context.Context, namespace, stsName string, requiredQuorum int) (bool, int, error) {
	sts, err := c.k8s.AppsV1().StatefulSets(namespace).Get(ctx, stsName, metav1.GetOptions{})
	if err != nil {
		return false, 0, err
	}

	var labels []string
	for k, v := range sts.Spec.Selector.MatchLabels {
		labels = append(labels, fmt.Sprintf("%s=%s", k, v))
	}

	pods, err := c.k8s.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: strings.Join(labels, ","),
	})
	if err != nil {
		return false, 0, err
	}

	readyCount := 0
	for _, pod := range pods.Items {
		// Skip pods that are being deleted (have a deletion timestamp)
		if pod.DeletionTimestamp != nil {
			continue
		}
		if pod.Status.Phase != corev1.PodRunning {
			continue
		}
		// Check if all containers are ready
		allContainersReady := true
		for _, containerStatus := range pod.Status.ContainerStatuses {
			if !containerStatus.Ready {
				allContainersReady = false
				break
			}
		}
		if allContainersReady && len(pod.Status.ContainerStatuses) > 0 {
			readyCount++
		}
	}

	hasQuorum := readyCount >= requiredQuorum
	return hasQuorum, readyCount, nil
}
