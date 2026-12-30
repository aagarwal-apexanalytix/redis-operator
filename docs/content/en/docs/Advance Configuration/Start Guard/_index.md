---
title: "Start Guard"
linkTitle: "Start Guard"
weight: 45
date: 2026-12-30T00:00:00Z
description: >
  Keep a pod without data from starting as an empty master
---

A `RedisReplication` without storage loses the data of a pod when the pod or its Redis process restarts. Redis then
starts as an empty master, and it can take writes, or its replicas can copy the empty data, before Sentinel reacts.

With `startGuard` the pod first asks the Sentinels and the other pods. It starts as a replica of the master, or as a
read-only replica that Sentinel does not pick until it has its first full copy. It starts as a master only when the
Sentinels name it and all other pods answer that they are empty.

```yaml
spec:
  startGuard:
    sentinelService: my-sentinel-headless
    masterGroupName: myMaster
    downAfterMilliseconds: "5000"
    failoverTimeout: "30000"
    sentinelPasswordSecret:
      name: my-sentinel-secret
      key: password
```

## When it applies

It is off by default, and then nothing in the pod template changes. It has no effect when the set has a volume claim or
one pod, when the feature gate `GenerateConfigInInitContainer` is off, when the secret of the Sentinels has no name or key,
and when the own times of the liveness probe would kill a pod that needs 40 seconds before Redis runs. Such a set gets the
warning event `StartGuardIgnored` with the reason, again every hour.

A set without own liveness times gets fixed ones while the option is on: a delay of 10 seconds, then every 10 seconds, a
timeout of 5 seconds and 5 failures.

- The init container image must contain this version of the operator, else the pods do not start.
- Turning it on, and every change of `clusterSize` while it is on, changes the pod template.
- The operator needs the permission to read nodes. Without it a pod that does not run counts as one that may hold data.

## When no pod is a master

The operator promotes a pod as soon as it is proven that none holds data. If that is not possible, a helper in the pods
acts by itself, so that the set does not stay down:

| What a pod sees | What happens | After |
|---|---|---|
| a pod with data | Sentinel is asked for a failover, else that pod is promoted | 20 s + down-after + 20 s + 2 x failover timeout + 15 s |
| only empty pods | one of them is promoted | the same |
| empty pods and a silent one | an empty pod is promoted; **data that only the silent pod has is lost** | the same |
| nobody | it promotes itself; **if it was only cut off, its writes are lost later** | 10 minutes |

## Alarms

| Metric | Event | Meaning |
|---|---|---|
| | `StartGuardIgnored` | the option is on but has no effect, the set can lose its data as without it |
| `redisreplication_no_master` | `NoMaster` | no master for a minute, the set takes no writes |
| `redisreplication_empty_master_taken_total` | `EmptyMasterTaken` | an empty pod became the master while a silent pod or another master could hold data |
