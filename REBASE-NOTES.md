# Rebase notes: fork carries onto upstream 7dd3f3dc

Branch `rebase/onto-upstream-7dd3f3dc` rebases the fork's main onto upstream OT-CONTAINER-KIT/redis-operator
7dd3f3dc (v0.28.0 + 5). The rebase itself is 18859b64; the commits after it add the retired Pod IP sentinel
vote fix (see the last section). Every file:line below was checked at 4a1bb3b4.

## Tests

- All unit tests and `go vet ./...`: clean.
- envtest TestAPIs with Kubernetes 1.31.0 binaries: redisreplication at head ok (21.5s); redissentinel at
  base 18859b64 ok (12.6s).

## The 11 fork-main commits

| Fork commit | What | Where it lives at 4a1bb3b4 |
|---|---|---|
| 2d8589e0 | Sentinel boot and readiness | carried; pinned by internal/k8sutils/sentinel_readiness_probe_test.go (TestSentinelReadinessProbe_*, TestSentinelReadinessScript_Decision) |
| 6c7d3c8a | CVE bumps | grpc bump dropped (upstream already has it); gorilla/websocket v1.5.3 carried at go.mod:77 |
| b5dc0e81 | Previous rebase | fully contained in upstream, nothing to carry |
| b326903b | workflow_dispatch trigger | .github/workflows/ci.yaml:9 |
| 0bd17f6a | Promote a replica when no master | rewritten: promoteReplica at internal/controller/redisreplication/redisreplication_controller.go:766-797 (doc comment 766-776, func 777), called at :695; tests TestForkTotalMasterLoss* in fork_carries_test.go:84,104,123 |
| 6c7d3c8a/0b836843 | SLAVEOF only on change (0b836843) | internal/k8sutils/redis.go:1492 (skip when already replicating from the elected master); TestCreateMasterSlaveReplication_skipsRedundantReplicaof at internal/k8sutils/redis_replicaof_guard_test.go:234 |
| f4cc5fc8 | Atomic config rename | internal/agent/util/config.go:154 (os.Rename of the temp file); TestCommitReplacesByRenameNotTruncate at config_test.go:294 |
| 76f0f0c9 | Config writable by runtime user | internal/agent/util/config.go:73 (configFileMode 0o666); TestCommitWritableByRuntimeUser at config_test.go:197 |
| 7ab8a37f | Keep VolumeClaimTemplates the desired spec drops | rewritten: internal/k8sutils/statefulset.go:294-299 (reconcileVolumeClaimTemplates) calling preserveDroppedVolumeClaimTemplates at :345 |
| cf6bf88c | Orphaned-replica split-brain | redisreplication_controller.go:282 (attachedReplicasKnown) and :326 (resolveMultiMaster); TestForkSplitBrain* in fork_carries_test.go:42,64; orphaned_replicas_test.go |
| cf1d993e | FQDN replicaof stitch | internal/k8sutils/redis.go, redis_replicaof_guard_test.go, .github/workflows/publish-image-fork.yaml |

Line corrections against the earlier draft list: the SLAVEOF skip is at redis.go:1492, not :1341 (:1341 is the
redisReplicationPort constant it compares against); promoteReplica's func line is :777; the split-brain guard
attachedReplicasKnown is at :282.

## 0bd17f6a (promote when no master): original vs rewritten

The original added an inline `len(masterNodes) == 0 && len(slaveNodes) > 0` branch to reconcileRedis that,
unless the topology was incomplete, elected status.masterNode when it was still one of the observed replicas and
running, else the first replica, then called createRedisReplicationLink, which issues SLAVEOF NO ONE on the
elected pod before re-pointing the others. Upstream 7dd3f3dc restructured reconcileRedis around a topology and
sentinel observation, so the carry is rewritten as promoteReplica, called from the zero-master path at :695. The
core behaviour is the same: same trigger, the incomplete-topology guard is kept (TestForkTotalMasterLossSkipsPromotionWhenTopologyIsIncomplete),
the recorded master is still preferred only when it is an observed, running replica, and SLAVEOF NO ONE is still
issued (redis.go:1436-1444). Differences: (1) the replica Sentinel currently names as master is preferred over
the recorded master, so the operator never fights a failover Sentinel already decided; (2) when the recorded
master is not usable it picks the highest replication offset (GetRedisReplicationBestMaster) before falling back
to the first replica, instead of going straight to the first replica; (3) createRedisReplicationLink now refuses
an elected pod that holds no keys while another pod does (TestForkTotalMasterLossRefusesEmptyPromotionTarget);
(4) a failure is returned as an error to the caller rather than logged with a fixed 60s requeue.

## 7ab8a37f (keep VolumeClaimTemplates): original vs rewritten

The original added an `else if !recreateStatefulSet && len(desired VCTs) < len(stored VCTs)` branch inside
patchStatefulSet that copied the stored templates and the storageCapacity annotation into the desired spec, so an
update that would drop an immutable VCT is not rejected and Reconcile does not abort before reconcileRedis.
Upstream moved the VCT handling into reconcileVolumeClaimTemplates; the carry now sits as its first branch
(statefulset.go:295-299): when hasVolumeClaimTemplates does not match (not the equal-count resize case), not
recreating, and the desired spec has fewer templates, preserveDroppedVolumeClaimTemplates copies the stored
templates and annotation. It is equivalent: same condition (strictly fewer, not `!=`, so the add case still
fails loudly), same non-recreate scope, same annotation copy to avoid an Update on every reconcile. The only
difference is that the annotation is copied only when the stored StatefulSet carries it (no empty value is
written), and the function now returns (false, nil) for this path, meaning "no capacity change".

## Retired Pod IP sentinel vote fix (new on this branch)

Problem (portal-dev, 2026-12-20): after a full roll every Redis pod has a new Pod IP, several pods claim
master, and sentinels still vote for retired Pod IPs, so the election stays Pending and the set never
converges.

- 4dc56c24: reproduces the stall (internal/controller/common/redis/check_sentinel_retired_test.go).
- e598f2e5 (wip): drops votes for IP literals no current pod owns. Fixed the stall but broke 4 single-master
  tests that rely on the retired address winning so upstream #2016 recovery fires.
- d7530ad1 (wip): narrows the filter to the multi-master recheck (SentinelVoters.IgnoreRetiredVotes). Still red
  on the all-masters retired-address recovery cases and on monitored_voters_disagree.
- 8197a372 (fix): two-pass ObserveSentinels in check_sentinel.go. The full view is counted first; only with
  IgnoreRetiredVotes, retired votes present, no failover running and a Pending or disputed result is the
  election re-run without them. An agreed dead-address quorum stays with upstream #2016 recovery. Reverts the
  early Pending bypass in reconcileRedisLinks.
- 4a1bb3b4: TestObserveSentinelsConvergesOnOneMasterAfterFullRoll
  (internal/controller/common/redis/check_sentinel_multimaster_roll_test.go:15): full roll, split sentinels,
  converges on one live master.

Not done on this branch: no image build, no iac change, no canary.
