package redis

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	// foreignRounds is how often the Sentinels of a set are reset for one address of another set.
	foreignRounds    = 3
	foreignRoundWait = 5 * time.Minute
	// foreignSetWait keeps the rounds for different addresses of one set apart.
	foreignSetWait = time.Minute
	// foreignHunt is how long the check runs more often for an address that is connected.
	foreignHunt = 30 * time.Minute
	// foreignGoneAfter without the address makes the next time a new mix-up with its own hunt.
	foreignGoneAfter = 5 * time.Minute
	// foreignForgetAfter allows new rounds, and a new hunt, after the last round.
	foreignForgetAfter = time.Hour
)

// foreignRecord counts the rounds for one address of another set.
type foreignRecord struct {
	rounds             int
	first, last, round time.Time // when it was seen first and last, and when the last round was
	repeat             bool      // a reset of the last round failed, do the next one at once
}

func (h *healer) clock() time.Time {
	if h.now != nil {
		return h.now()
	}
	return time.Now()
}

func foreignKey(rs *rsvb2.RedisSentinel, host string) string {
	return rs.Namespace + "/" + rs.Name + "/" + host
}

func (h *healer) foreignRecordOf(rs *rsvb2.RedisSentinel, host string) foreignRecord {
	now := h.clock()
	h.foreign.Range(func(key, value any) bool {
		if now.Sub(value.(foreignRecord).last) >= foreignForgetAfter {
			h.foreign.Delete(key)
		}
		return true
	})
	record := foreignRecord{first: now, last: now}
	if value, ok := h.foreign.Load(foreignKey(rs, host)); ok {
		record = value.(foreignRecord)
	}
	newRounds := record.rounds > 0 && now.Sub(record.round) >= foreignForgetAfter
	if newRounds {
		record.rounds = 0
	}
	if newRounds || now.Sub(record.last) >= foreignGoneAfter {
		record.first, record.repeat = now, false
	}
	record.last = now
	h.foreign.Store(foreignKey(rs, host), record)
	return record
}

// huntForeign reports whether to look again soon for the moment in which a held cache of another set is
// back at its own master.
func (h *healer) huntForeign(rs *rsvb2.RedisSentinel, host string) bool {
	record, now := h.foreignRecordOf(rs, host), h.clock()
	if record.rounds >= foreignRounds {
		return false
	}
	if record.repeat {
		return now.Sub(record.round) < foreignHunt
	}
	return now.Sub(record.round) >= foreignRoundWait && now.Sub(record.first) < foreignHunt
}

// mustRepeat reports whether a reset of the last round of this set failed some seconds ago.
func (h *healer) mustRepeat(rs *rsvb2.RedisSentinel) bool {
	return h.anyForeign(rs, func(record foreignRecord) bool {
		return record.repeat && record.rounds < foreignRounds && h.clock().Sub(record.round) < foreignSetWait
	})
}

func (h *healer) anyForeign(rs *rsvb2.RedisSentinel, match func(foreignRecord) bool) (found bool) {
	h.foreign.Range(func(key, value any) bool {
		found = strings.HasPrefix(key.(string), foreignKey(rs, "")) && match(value.(foreignRecord))
		return !found
	})
	return found
}

// dropAttached holds the entries that the master itself lists as its replicas; the Sentinels see that some
// seconds later. It holds all of them while the master does not list every replica of this set: after a
// reset a Sentinel knows only what the master lists. A master that cannot be read, or is none, stops the
// check.
func (h *healer) dropAttached(ctx context.Context, rr *rrvb2.RedisReplication, pods []corev1.Pod, master string, stale *staleSet) error {
	if len(stale.foreign) == 0 {
		return nil
	}
	password, err := GetPassword(ctx, h.k8s, rr.Namespace, rr.Spec.KubernetesConfig.ExistingPasswordSecret)
	if err != nil {
		return err
	}
	pod := pods[slices.IndexFunc(pods, func(pod corev1.Pod) bool { return pod.Name == master })]
	conn, err := createConnectionInfo(ctx, pod, password, rr.Spec.TLS, h.k8s, rr.Namespace, "6379")
	if err != nil {
		return err
	}
	info, err := h.redis.Connect(conn).ReplicationInfo(ctx)
	if err != nil {
		return fmt.Errorf("replicas of master %s: %w", master, err)
	}
	if !strings.Contains(info, "role:master") {
		return fmt.Errorf("pod %s does not report the master role", master)
	}
	attached := redis.AttachedReplicaHosts(info)
	for i := range attached {
		attached[i] = addressHost(attached[i])
	}
	missing := detachedReplica(pods, master, attached)
	if missing != "" {
		log.FromContext(ctx).Info("Not resetting the Sentinels that list a cache of another set: a replica of this set is not connected to its master", "replica", missing)
	}
	stale.holdForeign(func(host string) bool { return missing != "" || slices.Contains(attached, host) })
	return nil
}

// detachedReplica returns the name of a pod of the set that is neither the master nor attached to it.
func detachedReplica(pods []corev1.Pod, master string, attached []string) string {
	for i := range pods {
		isPod := func(host string) bool { return podWithHost(pods[i:i+1], host) != nil }
		if pods[i].Name != master && !slices.ContainsFunc(attached, isPod) {
			return pods[i].Name
		}
	}
	return ""
}

// forgetForeign (FORK) ends a mix-up with another set. A Sentinel that lists a running cache of another set
// makes it a replica of this set, and it loses its data. One Sentinel at a time does not help: one that
// still lists the cache connects it again, and those already reset read it from the master. So all that list
// it are reset one right after the other, while it is not connected.
//
// The price: a Sentinel finds its replicas again only through the master, about 1 s later, or up to 10 s
// when it refuses the shorter period, see shortenInfoPeriod. When the master dies before that, no Sentinel
// knows a replica and there is no failover, also not later: the set waits until the pod of the master is
// back. Replicas that reach it again on their own copy it, and when it came back without data, theirs is
// gone too. Those that do not are attached by the RedisReplication controller, which refuses an empty
// master while a replica holds data: that needs a person. Replicas linked by the name of the master's pod
// reach it on their own, so there the loss is what to expect. That is why there are few rounds, and none
// while something else is wrong with the set.
//
// It returns the hosts for which the limit is reached, and whether Sentinels were reset.
func (h *healer) forgetForeign(ctx context.Context, rs *rsvb2.RedisSentinel, pods []corev1.Pod, foreign []staleEntry) ([]string, bool, error) {
	due, gaveUp := h.dueForeign(ctx, rs, foreign)
	if len(due) == 0 {
		return gaveUp, false, nil
	}
	var views []sentinelView
	var names []string
	for _, entry := range foreign {
		if slices.Contains(due, entry.host) && !slices.Contains(names, entry.view.pod) {
			views, names = append(views, entry.view), append(names, entry.view.pod)
		}
	}
	defer h.restoreInfoPeriod(ctx, rs)
	short, err := h.shortenInfoPeriod(ctx, rs, views)
	if err != nil {
		return gaveUp, false, err
	}
	h.dropForgotten(rs, func(host string) bool { return slices.Contains(due, host) })
	h.countRound(ctx, rs, due, names)
	group := rs.Spec.RedisSentinelConfig.MasterGroupName
	var errs []error
	for _, view := range views {
		if err := resetInTime(ctx, view.service, group); err != nil {
			errs = append(errs, fmt.Errorf("reset of %s: %w", view.pod, err))
		}
	}
	for _, host := range due {
		// One that still lists the address starts it all over again: count the round, but do not wait. When
		// the repetition fails too, the next one waits.
		record := h.foreignRecordOf(rs, host)
		record.repeat = len(errs) > 0 && !record.repeat
		h.foreign.Store(foreignKey(rs, host), record)
	}
	h.awaitReplicas(ctx, group, pods, short)
	return gaveUp, true, errors.Join(errs...)
}

func resetInTime(ctx context.Context, sentinel redis.Service, group string) error {
	ctx, cancel := context.WithTimeout(ctx, resetTimeout)
	defer cancel()
	return sentinel.SentinelReset(ctx, group)
}

// dueForeign returns the hosts for which a round is due and those for which the limit is reached.
func (h *healer) dueForeign(ctx context.Context, rs *rsvb2.RedisSentinel, foreign []staleEntry) (due, gaveUp []string) {
	logger := log.FromContext(ctx)
	var seen []string
	setWait := time.Duration(0)
	h.anyForeign(rs, func(record foreignRecord) bool {
		if !record.repeat {
			setWait = max(setWait, foreignSetWait-h.clock().Sub(record.round))
		}
		return false
	})
	for _, entry := range foreign {
		if slices.Contains(seen, entry.host) {
			continue
		}
		seen = append(seen, entry.host)
		record := h.foreignRecordOf(rs, entry.host)
		wait := max(setWait, foreignRoundWait-h.clock().Sub(record.round))
		if record.repeat {
			wait = 0
		}
		switch {
		case record.rounds >= foreignRounds:
			logger.Info("WARNING: the Sentinels still list a cache of another set, limit of resets reached", "entry", entry.host,
				"rounds", record.rounds, "maxRounds", foreignRounds, "nextTryIn", (foreignForgetAfter - h.clock().Sub(record.round)).Round(time.Second).String())
			gaveUp = append(gaveUp, entry.host)
		case wait > 0:
			logger.Info("The Sentinels list a cache of another set, waiting for the next round", "entry", entry.host,
				"rounds", record.rounds, "maxRounds", foreignRounds, "nextRoundIn", wait.Round(time.Second).String())
		default:
			due = append(due, entry.host)
		}
	}
	return due, gaveUp
}

func (h *healer) countRound(ctx context.Context, rs *rsvb2.RedisSentinel, hosts, sentinels []string) {
	for _, host := range hosts {
		record := h.foreignRecordOf(rs, host)
		record.rounds, record.round = record.rounds+1, h.clock()
		h.foreign.Store(foreignKey(rs, host), record)
		log.FromContext(ctx).Info("WARNING: resetting all Sentinels that list a cache of another set", "sentinels", sentinels, "entry", host,
			"round", record.rounds, "maxRounds", foreignRounds, "waitBetweenRounds", foreignRoundWait.String())
	}
}
