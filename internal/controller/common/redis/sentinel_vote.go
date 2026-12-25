package redis

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/k8sutils"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// sentinelVoteTimeout bounds the question to one sentinel, so that a sentinel on a dead node does
// not hold up the reconcile.
const sentinelVoteTimeout = 3 * time.Second

// SentinelVote is what the RedisSentinel resources that monitor a RedisReplication say about its master.
// The zero value means that no sentinel has a say: there is none, or none names a pod of the set
// (first start, or every sentinel holds the address of a pod that is gone).
type SentinelVote struct {
	// Master is the pod a majority of the sentinels names.
	Master string
	// Undecided means that sentinels exist but do not agree on a master now.
	Undecided bool
	// Contested is set with Undecided when a sentinel names a pod of the set or runs a failover, as
	// opposed to sentinels that only cannot be reached.
	Contested bool
}

// AllowsOnly reports whether master may be treated as the one master out of the pods seen as
// masters. It is false while a sentinel names another pod.
func (v SentinelVote) AllowsOnly(master string) bool {
	if v.Undecided {
		return !v.Contested
	}
	return v.Master == "" || v.Master == master
}

// SentinelObserver asks standalone sentinels (RedisSentinel resources) for the master of a RedisReplication.
type SentinelObserver struct {
	Client    client.Reader
	K8sClient kubernetes.Interface
	Redis     redis.Client
}

func NewSentinelObserver(reader client.Reader, clientset kubernetes.Interface) *SentinelObserver {
	return &SentinelObserver{Client: reader, K8sClient: clientset, Redis: redis.NewClient()}
}

// Observe returns the vote of the sentinels that monitor rr. A nil observer knows no sentinels.
func (o *SentinelObserver) Observe(ctx context.Context, rr *rrvb2.RedisReplication) (SentinelVote, error) {
	if o == nil {
		return SentinelVote{}, nil
	}
	list := &rsvb2.RedisSentinelList{}
	if err := o.Client.List(ctx, list, client.InNamespace(rr.Namespace)); err != nil {
		return SentinelVote{}, fmt.Errorf("list redis sentinels: %w", err)
	}
	var result SentinelVote
	for i := range list.Items {
		rs := &list.Items[i]
		if rs.DeletionTimestamp != nil || rs.Spec.RedisSentinelConfig == nil || rs.Spec.RedisSentinelConfig.RedisReplicationName != rr.Name {
			continue
		}
		vote, err := o.observeGroup(ctx, rs, rr)
		if err != nil {
			return SentinelVote{}, err
		}
		result = result.combine(vote)
	}
	return result, nil
}

// combine merges the votes of two sentinel groups that monitor the same replication.
func (v SentinelVote) combine(other SentinelVote) SentinelVote {
	switch {
	case v == SentinelVote{}:
		return other
	case other == SentinelVote{} || v == other:
		return v
	default:
		return SentinelVote{Undecided: true, Contested: v.Contested || other.Contested || v.Master != "" || other.Master != ""}
	}
}

func (o *SentinelObserver) observeGroup(ctx context.Context, rs *rsvb2.RedisSentinel, rr *rrvb2.RedisReplication) (SentinelVote, error) {
	sts, err := o.K8sClient.AppsV1().StatefulSets(rs.Namespace).Get(ctx, rs.GetStatefulSetName(), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return SentinelVote{}, nil // first start: the sentinels are created after the replication is ready
	}
	if err != nil {
		return SentinelVote{}, fmt.Errorf("get sentinel statefulset: %w", err)
	}
	if ptr.Deref(sts.Spec.Replicas, 1) == 0 {
		return SentinelVote{}, nil
	}
	pods, err := o.K8sClient.CoreV1().Pods(rs.Namespace).List(ctx, metav1.ListOptions{LabelSelector: metav1.FormatLabelSelector(sts.Spec.Selector)})
	if err != nil {
		return SentinelVote{}, fmt.Errorf("list sentinel pods: %w", err)
	}
	password, err := (&checker{k8s: o.K8sClient}).GetPassword(ctx, rs.Namespace, rs.Spec.KubernetesConfig.ExistingPasswordSecret)
	if err != nil {
		log.FromContext(ctx).Error(err, "Cannot ask the sentinels, their password could not be read", "redisSentinel", rs.Name)
		return SentinelVote{Undecided: true}, nil
	}
	members, err := k8sutils.GetRedisReplicationMembers(ctx, o.K8sClient, rr)
	if err != nil {
		return SentinelVote{}, fmt.Errorf("get replication pods: %w", err)
	}

	ballots := make([]sentinelBallot, 0, len(pods.Items))
	silent := 0
	for _, pod := range pods.Items {
		// Running is enough: a sentinel can be held out of readiness until its master is known.
		if pod.Status.Phase != corev1.PodRunning || pod.Status.PodIP == "" {
			continue
		}
		if pod.DeletionTimestamp != nil {
			silent++
			continue
		}
		fields, err := o.ask(ctx, rs, pod, password)
		if ctx.Err() != nil {
			return SentinelVote{}, ctx.Err()
		}
		if err == nil {
			var ballot sentinelBallot
			if ballot, err = newSentinelBallot(fields, members); err == nil {
				ballots = append(ballots, ballot)
				continue
			}
		}
		silent++
		log.FromContext(ctx).Info("A sentinel did not say which master it monitors", "pod", pod.Name, "error", err.Error())
	}
	size := max(int(ptr.Deref(rs.Spec.Size, 1)), int(ptr.Deref(sts.Spec.Replicas, 1)))
	return countSentinelBallots(ballots, silent, size), nil
}

func (o *SentinelObserver) ask(ctx context.Context, rs *rsvb2.RedisSentinel, pod corev1.Pod, password string) (map[string]string, error) {
	ctx, cancel := context.WithTimeout(ctx, sentinelVoteTimeout)
	defer cancel()
	conn := sentinelConnectionInfo(ctx, pod, password, rs.Spec.TLS, o.K8sClient, rs.Namespace)
	return o.Redis.Connect(conn).SentinelMaster(ctx, rs.Spec.RedisSentinelConfig.MasterGroupName)
}

// sentinelBallot is the answer of one sentinel.
type sentinelBallot struct {
	pod      string // pod of the set the sentinel names, "" when it names none
	unknown  bool   // names an address that may belong to a pod of the set that has no IP yet
	failover bool
	epoch    uint64
}

func newSentinelBallot(fields map[string]string, members k8sutils.RedisReplicationMembers) (sentinelBallot, error) {
	host := fields["ip"]
	if addr, err := netip.ParseAddr(host); host == "" || (err == nil && addr.IsUnspecified()) {
		return sentinelBallot{}, nil // monitors nothing yet
	}
	epoch, err := strconv.ParseUint(fields["config-epoch"], 10, 64)
	if err != nil {
		return sentinelBallot{}, fmt.Errorf("read config-epoch: %w", err)
	}
	ballot := sentinelBallot{
		pod:      members.PodOf(host),
		failover: slices.Contains(strings.Split(fields["flags"], ","), "failover_in_progress"),
		epoch:    epoch,
	}
	ballot.unknown = ballot.pod == "" && !members.Complete
	return ballot, nil
}

// countSentinelBallots decides over the answers of a group of size sentinels. silent is the number of
// running sentinels that gave no answer.
//
// Only the newest config-epoch counts: right after a failover one sentinel names the new master and
// the others still name the old one, so a plain majority would bring the old master back.
func countSentinelBallots(ballots []sentinelBallot, silent, size int) SentinelVote {
	majority := max(size, len(ballots))/2 + 1
	var newest uint64
	contested, failover := false, false
	for _, b := range ballots {
		newest = max(newest, b.epoch)
		contested = contested || b.failover || b.unknown || b.pod != ""
		failover = failover || b.failover || b.unknown
	}
	undecided := SentinelVote{Undecided: true, Contested: contested}
	if failover {
		return undecided
	}
	if !contested {
		// Sentinels without a running pod must not be waited for. After an outage of all pods the
		// statefulset starts the second sentinel only when the first is ready, and that one waits for
		// a master.
		if silent == 0 || len(ballots) >= majority {
			return SentinelVote{}
		}
		return undecided
	}

	votes := map[string]int{}
	named := map[string]bool{}
	for _, b := range ballots {
		if b.pod == "" {
			continue
		}
		named[b.pod] = true
		if b.epoch == newest {
			votes[b.pod]++
		}
	}
	for pod, count := range votes {
		if count >= majority {
			return SentinelVote{Master: pod}
		}
		// A sentinel that names no living pod (just started, or it holds the address of a pod that is
		// gone) abstains. If a majority answered and nobody names another pod, there is no dispute.
		if len(ballots) >= majority && len(named) == 1 {
			return SentinelVote{Master: pod}
		}
	}
	return undecided
}
