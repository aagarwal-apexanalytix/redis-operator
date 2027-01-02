package redis

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// A Sentinel reads its replicas from the master once per INFO period, and a reset does not start that
// period anew. So a Sentinel that was reset has nothing to promote for up to 10 s. During a round it gets a
// shorter period, which it does not save: it has the default again after its own restart.
const (
	defaultInfoPeriod = 10 * time.Second
	// roundInfoPeriod is a value that nobody else sets, so that it is found after a restart of the operator.
	roundInfoPeriod   = 1001 * time.Millisecond
	infoPeriodTimeout = 2 * time.Second
	resetTimeout      = 3 * time.Second
	restoreTimeout    = 10 * time.Second // for all Sentinels together
	// learnWait is how long a round waits for the replicas at most, learnPoll how often it looks.
	learnWait = 5 * time.Second
	learnPoll = 200 * time.Millisecond
)

// shortenInfoPeriod returns the Sentinels that ask for their replicas more often now. A round does without
// it when a Sentinel refuses. When one does not answer, there must be no round: its node can be gone,
// together with the master, and a reset would end the failover that the others start.
func (h *healer) shortenInfoPeriod(ctx context.Context, rs *rsvb2.RedisSentinel, views []sentinelView) (short []sentinelView, err error) {
	ctx, cancel := context.WithTimeout(ctx, infoPeriodTimeout)
	defer cancel()
	h.infoPeriodsKept.Delete(foreignKey(rs, ""))
	for _, view := range views {
		if err := h.shortenOne(ctx, foreignKey(rs, view.pod), view.service); err != nil {
			if !redis.IsRefused(err) {
				return nil, fmt.Errorf("no reset, %s does not answer: %w", view.pod, err)
			}
			log.FromContext(ctx).Info("WARNING: a Sentinel cannot ask for its replicas more often during the round, going on without that",
				"sentinel", view.pod, "refused", true, "error", err.Error())
			continue
		}
		short = append(short, view)
	}
	return short, nil
}

func (h *healer) shortenOne(ctx context.Context, key string, sentinel redis.Service) error {
	period, err := sentinel.SentinelInfoPeriod(ctx)
	if err != nil {
		return err
	}
	if period != roundInfoPeriod {
		h.infoPeriods.Store(key, period)
	}
	return sentinel.SetSentinelInfoPeriod(ctx, roundInfoPeriod)
}

// awaitReplicas waits until the Sentinels track every pod of the set again. It returns false when it gave up. A
// Sentinel that refused the short INFO period is not in views: WatchMaster covers a loss of the master there.
func (h *healer) awaitReplicas(ctx context.Context, group string, pods []corev1.Pod, views []sentinelView) bool {
	pause := h.pause
	if pause == nil {
		pause = time.Sleep
	}
	end := h.clock().Add(learnWait)
	limited, cancel := context.WithTimeout(ctx, learnWait)
	defer cancel()
	inTime := func() bool { return limited.Err() == nil && h.clock().Before(end) }
	for inTime() {
		views = slices.DeleteFunc(slices.Clone(views), func(view sentinelView) bool {
			if !inTime() {
				return false
			}
			replicas, err := view.service.SentinelReplicaStates(limited, group)
			return err == nil && !slices.ContainsFunc(pods, func(pod corev1.Pod) bool {
				return pod.Name != view.master && !tracksPod(replicas, &pod)
			})
		})
		if len(views) == 0 {
			return true
		}
		pause(learnPoll)
	}
	log.FromContext(ctx).Info("WARNING: Sentinels do not track every pod of the set again yet", "sentinels", len(views))
	return false
}

// restoreInfoPeriod gives every Sentinel its own INFO period back. It runs after each round, also when the
// operator stops, and on each check until every Sentinel answered once: that covers one that did not answer
// and an operator that was killed during a round.
func (h *healer) restoreInfoPeriod(ctx context.Context, rs *rsvb2.RedisSentinel) {
	set := foreignKey(rs, "")
	if _, kept := h.infoPeriodsKept.Load(set); kept {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), restoreTimeout)
	defer cancel()
	read := 0
	err := forEachSentinelPod(ctx, h.k8s, h.redis, rs, func(pod *corev1.Pod, sentinel redis.Service) error {
		err := h.restoreOne(ctx, foreignKey(rs, pod.Name), sentinel)
		if err != nil && !redis.IsRefused(err) {
			return err
		}
		read++
		return nil
	})
	if err != nil {
		log.FromContext(ctx).Info("WARNING: could not check how often a Sentinel sends INFO, trying again on the next check", "error", err.Error())
		return
	}
	if read == int(rs.Spec.GetSentinelCounts("sentinel")) {
		h.infoPeriodsKept.Store(set, true)
	}
}

func (h *healer) restoreOne(ctx context.Context, key string, sentinel redis.Service) error {
	ctx, cancel := context.WithTimeout(ctx, infoPeriodTimeout)
	defer cancel()
	period, err := sentinel.SentinelInfoPeriod(ctx)
	if err != nil {
		return err
	}
	if period == roundInfoPeriod {
		own, _ := h.infoPeriods.Load(key)
		before, _ := own.(time.Duration)
		if err := sentinel.SetSentinelInfoPeriod(ctx, cmp.Or(before, defaultInfoPeriod)); err != nil {
			return err
		}
	}
	h.infoPeriods.Delete(key)
	return nil
}
