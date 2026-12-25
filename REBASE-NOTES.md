# Rebase notes: the fork on upstream 2be25ee7

Branch `rebase/onto-upstream-2be25ee7` merges upstream OT-CONTAINER-KIT/redis-operator main at 2be25ee7 (release
v0.28.1 plus one chart change) into the branch `rebase/onto-upstream-7dd3f3dc`, and adds everything fork main got
since (#16). It replaces that branch, which was never merged or built.

## Base

Upstream main is healthy at 2be25ee7: vet and all Go tests pass here, its own checks are green, and the only change
after the release v0.28.1 is in the chart (tolerateAllTaints).

## Fork fixes

Each fix was taken out in turn; the named test turned red.

| Fork commit | What it does | Where it is now | Test that turns red without it |
|---|---|---|---|
| cf1d993e | replicas follow the master by DNS name, kept on every reconcile | `linkReplicationByHostname`, `enforceReplicaAddresses`, `GetRedisReplicationDriftedReplicas` | TestCreateMasterSlaveReplicationTargetAddress, TestReconcileEnforcesTheMasterAddress, TestLinkReplicationByHostname |
| cf6bf88c | two masters plus an orphaned replica are repaired, never on an unreadable count | `reconcileMultipleMasters`, `attachedReplicasKnown` | TestForkSplitBrainWithOrphanedReplicaElectsRecordedMaster, TestForkSplitBrainDoesNotElectWhenReplicaCountsAreUnknown |
| 7ab8a37f | stored VolumeClaimTemplates are kept when the desired spec drops them | `preserveDroppedVolumeClaimTemplates` | TestPatchStatefulSetPreservesStoredVCTWhenDesiredHasNone, TestPatchStatefulSetCarriesStorageCapacityAnnotationWithPreservedVCT |
| 0bd17f6a | a replica is promoted when no master is left | `promoteReplica`, `promote`, SLAVEOF NO ONE in `createMasterSlaveReplication` | TestForkTotalMasterLossPromotesRecordedReplica, TestReconcileRedisPromotesAReplicaWhenNoMasterRemains, TestCreateMasterSlaveReplication_restitchesDriftedReplica |
| 76f0f0c9 | generated config can be written by the runtime user | `configFileMode` | TestCommitWritableByRuntimeUser |
| f4cc5fc8 | config is replaced by a rename | `writeConfigFileAtomic` | TestCommitReplacesByRenameNotTruncate, TestCommitReplacesFileItCannotOpenForWriting |
| 0b836843 | no SLAVEOF that changes nothing | `isAlreadyReplicaOf` | TestCreateMasterSlaveReplication_skipsRedundantReplicaof |
| b326903b | CI can be started by hand | .github/workflows/ci.yaml | none, workflow only |
| b5dc0e81 | ExpandExternalConfig is written the same way; the address is enforced with an embedded Sentinel too | `ExpandExternalConfig`, `verifyEnforcedMaster` | TestExpandExternalConfigReplacesAFileItCannotWrite, TestReconcileEnforcesTheMasterAddressWithEmbeddedSentinel |
| 6c7d3c8a | grpc v1.83.2, gorilla/websocket v1.5.3 | go.mod (grpc comes from upstream now) | TestDependencyFloor (from #17) |
| 2d8589e0 | a sentinel boots on the master of its peers, is ready only with a real one, and is reached by IP while it is not ready | peers.go, `sentinelMasterReadinessScript`, `configureSentinelPodTLS` | Test_GenerateConfig_MonitorLineFromPeers, TestSentinelReadinessScript_Decision, TestSentinelHealerDialsUnreadyTLSSentinelByIP |
| 573e80e2 | the sentinels decide between masters; only pods of the set count as replicas | `ObserveSentinels`, `resolveMultiMaster`, `RedisReplicationMembers` | TestObserveSentinelVote, TestReconcileRedisFollowsStandaloneSentinels, TestGetMasterFromReplication, TestGetRedisReplicationRealMasterCountsOnlyPodsOfTheSet, TestReconcileSentinelDoesNotPutTheOldMasterBack |

## One vote instead of two

Upstream's `ObserveSentinels` and the vote of #16 did the same job. Upstream's one stays, because the embedded and the
standalone Sentinel share it, with these rules of the fork:

1. A foreign reader is no replica. Only pods of the set count.
2. A vote for a Pod IP that no pod of the complete set has any more cannot block. One such vote in the newest
   config-epoch and two for one living pod: the living pod. This also works in the RedisSentinel controller, which then
   points the stale sentinel at the master. The version of this on the 7dd3f3dc branch had no effect there, and none in
   the replication controller either, because the first observation returned before it.
3. When the only votes for a living pod are older than a vote for a gone address, a failover away from that pod has
   happened. Nobody has a say and the operator elects. #16 waited without an end.
4. A quorum decides between several masters also while one sentinel is down or still names an older master.
5. The quorum names a pod that is itself a replica, and no master has a replica: that pod is promoted, or one that holds
   data when it is empty. #16 waited without an end; this was seen after all pods were replaced at once.
6. When only the first sentinel is back and knows no master, the operator elects. The next sentinel starts only after
   the first is ready.

No agreement still means no change.

## Differences in behaviour

Compared with fork main (573e80e2):

- Promotion order when no master is left: the pod the sentinels name, the recorded one, the highest offset, the first.
  Before: the pod the sentinels name, the recorded one, the first. Wanted.
- An empty pod is never made the master of a pod that holds data (upstream #1935). A replica that would be promoted
  gives way to a pod with data. Several masters: the operator refuses and logs it every 60 s. Wanted.
- A returning old master that the sentinels track as a replica is left to them; the operator looks again after 5 s
  (upstream #1940). A pod they do not track is linked by the operator. Wanted.
- With `resolveHostnames: "no"` on the RedisSentinel the replicas are linked by IP. Before: always by name. A Sentinel
  that does not resolve names would set the IP back. Wanted.
- Two RedisSentinels for one replication are an error (upstream).
- The embedded Sentinel keeps upstream's rules for rules 4 and 5.
- VolumeClaimTemplates: same behaviour. The size annotation is copied only when it exists.

New from upstream, relevant for sets without an embedded Sentinel:

- The pod template of a RedisReplication with `additionalRedisConfig` gets a checksum of that ConfigMap. **A change of
  the ConfigMap now restarts the pods**, and so does a change of a referenced Secret (#1813).
- The operator watches the metadata of all ConfigMaps and Secrets it may see. Its memory use grows with their number.
- Sentinel settings are compared every 30 s and only differences are sent (#1989, #2021). SENTINEL RESET only runs on
  stale entries (#1931).
- New field `spec.sentinel.pdb` (embedded Sentinel). No field was removed.
- Dependencies with known problems were updated: Go 1.26.11, x/net, x/text, grpc (#1997).
- The images work with chart 0.26.1: the permissions are the same.

## Tests of the fork that have a new name or place

All 101 tests that fork main has and its old base has not were compared by name. 93 are here under the same name.

| Test on fork main | Now |
|---|---|
| TestSentinelVoteAllowsOnly | TestReconcileRedisFollowsStandaloneSentinels (single master), TestReconcileEnforcesTheMasterAddress |
| TestSentinelAddressHost | address cases in check_sentinel_test.go (`addressHost`) |
| TestReconcileRedisAttachesReturningMasterUnderTheMasterSentinelMonitors | TestReconcileRedisFollowsStandaloneSentinels (two masters), TestReconcileRedisAttachesUntrackedMasterUnderTheMasterSentinelMonitors |
| TestReconcileRedisConfiguresSentinelForLoneMasterWhenTopologyIsComplete | TestReconcileEnforcesTheMasterAddressWithEmbeddedSentinel, TestReconcileConfiguresUninitializedSentinelsForLoneMaster |
| TestReconcileRedisSkipsSentinelReconfigurationWhenSentinelCannotBeAsked | TestReconcileRedisSkipsSentinelReconfigurationWhenCandidateCannotBeFetched, TestReconcileReplicationWaitsWhenRecordedMasterHasNoReadableElection |
| TestReconcileRedisAbstainsWhenAttachedReplicaCountsAreUnreadable | TestForkSplitBrainDoesNotElectWhenReplicaCountsAreUnknown |
| TestReconcileRedisDoesNotPromoteOnIncompleteTopology | TestForkTotalMasterLossSkipsPromotionWhenTopologyIsIncomplete |
| Test_generateRedisSentinelContainerParams_ReadinessRequiresMaster | TestSentinelReadinessProbe_Generation |

One more test, in `hack/e2e-selector`, requires labels on every chainsaw test; the foreign reader test has them now.

## Checks

GitHub Actions is off for this repository, so everything ran on one machine.

- vet and all Go tests with envtest 1.31.0: green. 27 single changes, at least one per Go or go.mod fix: each turned a
  test red.
- kind (Kubernetes 1.37), chart 0.26.1, Redis and Sentinel 8.6.6, 3 + 3 pods, sentinel resources of their own,
  `resolveHostnames: "yes"`, `announceHostnames: "no"`, no storage. "Healthy" means one master, two attached replicas
  with its DNS name, three sentinels that name it, and all pods ready.

| Test | This branch | main-2d8589e0 |
|---|---|---|
| full rolls, all kinds together | 27, 0 stuck | 18, 0 stuck |
| template change, time to healthy | 41 to 56 s (15 rolls) | 68 to 138 s (9 rolls) |
| **template change, without writes** | **24 to 59 s, median 31 (18 rolls)** | **9 to 42 s, median 17 (15 rolls)** |
| three template changes in a row (3 rolls) | healthy after 44 to 46 s, 29 to 36 s without writes | not run |
| all six pods deleted | healthy after 82 to 87 s, 63 to 67 s without writes (6) | healthy after 71 to 102 s, 54 to 84 s without writes (3) |
| master pod lost, 3 times | healthy after 26 to 28 s, 5 to 6 s without writes | not run |
| all sentinels lost, 3 times | healthy after 30 to 33 s, 12 to 13 s without writes | not run |
| the sentinels name a pod that is a replica with a broken link, made on purpose | 6 of 6 repaired in 24 to 27 s | 6 of 6 repaired in 24 to 25 s |
| a sentinel holds the address of a gone pod in a newer config-epoch, made on purpose | 6 of 6 repaired in 19 to 24 s | 6 of 6 repaired in 18 to 22 s |
| failover with a foreign reader on the old master | 12 of 12 kept, in 3 sets, see below | not run |
| TLS: install, 2 failovers, template change, all pods deleted | healthy each time | not run |

In one of the 27 rolls only three of the six pods had been replaced when the set was seen healthy.

**A template change takes longer without writes than with main-2d8589e0.** The cause was not examined.

The two states made on purpose do not tell this branch and main-2d8589e0 apart: both repair them. They were not made
with 573e80e2 in this comparison. What shows the repair on top of #16 is the Go tests that turn red without it.

Foreign reader: five sets were started. Two of the first three stopped with a timeout before their first failover, with
the reader attached to the master. The test driver had not waited until the reader was ready, so the script most likely
read an empty reader address. Two new sets with that wait passed. The chainsaw test has the wait.

A set without storage does not keep its data when all pods are replaced: none of 500 test keys was left after any of
the 24 rolls where this was measured, 12 with this branch and 12 with main-2d8589e0. The StatefulSet goes on to the
next pod before the new one has copied the data. This is not new.

### Upgrade and way back, three sets each time

| Change of the operator and init image | Pods replaced | Without writes |
|---|---|---|
| main-b5dc0e81 to this branch | all 6 | 14 to 30 s |
| this branch to main-b5dc0e81 | all 6 | 62 to 63 s |
| main-2d8589e0 to this branch (twice) | all 6 | 14 to 37 s |
| this branch to main-2d8589e0 (twice) | all 6 | 17 to 58 s |
| main-b5dc0e81 to this branch, init image unchanged | all 6 | 15 to 19 s |

Keeping the old init image saves nothing: the ConfigMap checksum and the readiness probe change the pod templates too.
The way back is the previous image; it replaces all pods once more.

## Open points

- The operator log of the last test run (foreign reader and TLS) had two lines that match "panic" or "forbidden". The
  cluster was deleted before they were read. The operator pods had not restarted, and namespaces were being deleted at
  that time, which can cause such a line. Look for both words in the log after the first install.
- The longer time without writes in a template change, see above.
- Sets without storage lose their content in a full roll, see above.
- The embedded Sentinel counts raw replicas in `orphanedReplicas` and `hasAttachedReplicas`, foreign readers included.
- Bootstrap from the peers does not check that the reported master answers as a master. The operator corrects it.
- A sentinel that cannot be reached does not stop the others from being set. The error is retried with a growing delay.
