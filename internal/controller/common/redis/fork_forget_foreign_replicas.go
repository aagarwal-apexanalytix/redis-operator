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
	// foreignHunt is how long the check runs more often for an address that is connected.
	foreignHunt = 30 * time.Minute
	// foreignForgetAfter starts the count and the hunt anew.
	foreignForgetAfter = time.Hour
)

// foreignRecord counts the rounds for one address of another set.
type foreignRecord struct {
	rounds      int
	seen, round time.Time // when it was seen first, and when the last round was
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
		record := value.(foreignRecord)
		if now.Sub(record.seen) >= foreignForgetAfter && now.Sub(record.round) >= foreignForgetAfter {
			h.foreign.Delete(key)
		}
		return true
	})
	record, _ := h.foreign.LoadOrStore(foreignKey(rs, host), foreignRecord{seen: now})
	return record.(foreignRecord)
}

// huntForeign reports whether to look again soon for the moment in which a connected cache of another set
// is back at its own master.
func (h *healer) huntForeign(rs *rsvb2.RedisSentinel, host string) bool {
	record, now := h.foreignRecordOf(rs, host), h.clock()
	return record.rounds < foreignRounds && now.Sub(record.round) >= foreignRoundWait && now.Sub(record.seen) < foreignHunt
}

// dropAttached moves the entries that the master itself lists as its replicas to the connected ones. The
// Sentinels see that some seconds later. A master that cannot be read, or is none, stops the check.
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
	for _, attached := range redis.AttachedReplicaHosts(info) {
		host := addressHost(attached)
		listed := func(entry staleEntry) bool { return entry.host == host }
		if slices.ContainsFunc(stale.foreign, listed) && !slices.Contains(stale.connected, host) {
			stale.connected = append(stale.connected, host)
		}
	}
	stale.foreign = slices.DeleteFunc(stale.foreign, func(entry staleEntry) bool { return slices.Contains(stale.connected, entry.host) })
	return nil
}

// forgetForeign (FORK) ends a mix-up with another set. A Sentinel that lists a running cache of another set
// makes it a replica of this set, and it loses its data. One Sentinel at a time does not help: one that
// still lists the cache connects it again, and those already reset read it from the master. So all that list
// it are reset one right after the other, while it is not connected. Until they have found their replicas
// again, some seconds later, this set cannot fail over. That is why the rounds are limited.
//
// It returns the hosts for which the limit is reached, and whether Sentinels were reset.
func (h *healer) forgetForeign(ctx context.Context, rs *rsvb2.RedisSentinel, foreign []staleEntry) ([]string, bool, error) {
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
	h.countRound(ctx, rs, due, names)
	var errs []error
	for _, view := range views {
		if err := view.service.SentinelReset(ctx, rs.Spec.RedisSentinelConfig.MasterGroupName); err != nil {
			errs = append(errs, fmt.Errorf("reset of %s: %w", view.pod, err))
		}
	}
	if len(errs) > 0 {
		// One that still lists the address starts it all over again: do not wait, but count the round.
		for _, host := range due {
			record := h.foreignRecordOf(rs, host)
			record.round = time.Time{}
			h.foreign.Store(foreignKey(rs, host), record)
		}
	}
	return gaveUp, true, errors.Join(errs...)
}

// dueForeign returns the hosts for which a round is due and those for which the limit is reached.
func (h *healer) dueForeign(ctx context.Context, rs *rsvb2.RedisSentinel, foreign []staleEntry) (due, gaveUp []string) {
	logger := log.FromContext(ctx)
	var seen []string
	for _, entry := range foreign {
		if slices.Contains(seen, entry.host) {
			continue
		}
		seen = append(seen, entry.host)
		record := h.foreignRecordOf(rs, entry.host)
		wait := foreignRoundWait - h.clock().Sub(record.round)
		switch {
		case record.rounds >= foreignRounds:
			logger.Info("WARNING: the Sentinels still list a cache of another set, limit of resets reached", "entry", entry.host,
				"rounds", record.rounds, "maxRounds", foreignRounds, "nextTryIn", (foreignForgetAfter - h.clock().Sub(record.round)).Round(time.Second).String())
			gaveUp = append(gaveUp, entry.host)
		case wait > 0:
			logger.Info("The Sentinels list a cache of another set again, waiting for the next round", "entry", entry.host,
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
