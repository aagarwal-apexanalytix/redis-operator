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
- Do not change `clusterSize` while pods are held back from an update (`OnDelete`, a partition): held pods keep the old
  number and can take a part of the set for all of it.
- Set `failoverTimeout` and `downAfterMilliseconds` to the values that the Sentinels really use. The default of 10000 for
  the failover timeout gives a limit of 80 seconds; 30000 gives 120 seconds.
- An own `replica-priority` is overwritten: 0 until the first copy, then 100, and 1 for a short time during a promotion.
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

A pod that does not answer, while a majority of the Sentinels names it as the master and does not see it down, is not silent:
only the path between the two pods is broken. The wait starts again as long as that is so, no pod is promoted and no failover
is asked for. After a minute the log of the pod says so with an alarm. When the named pod answers, its own answer counts.

The times count from the last look that found a master, and the 10 minutes from the last answer of any other pod or Sentinel.
Time in which a pod gets no answer from anybody does not count; with a network that keeps dropping out the set can stay
without a master, `NoMaster` says it.

After a promotion the helper goes on until a majority of the Sentinels names the new master, also when they refuse at
first or are back only later.

A promoted pod with data has `replica-priority` 1 from shortly before its promotion until a majority names it, so that the
failover that announces it does not choose another pod. The helper asks only a Sentinel that sees this pod as a master and
prefers it to all others. When there is none, the new master stays without a name for clients that ask the Sentinels: the
helper looks again every 10 seconds and gives an alarm after a minute, the operator tells the Sentinels in its normal round.
Until then a Sentinel can start a failover by itself and choose another pod by its offset; what was written to the new
master is then lost. The same can happen when the pod drops out between the check and the request.

Each helper puts a 1 that is left over back to 100 before it ends. The operator does so after a minute for a replica with its
copy, it does not see the 1 of a master. The start of a pod writes the priority new, but not when it finds a file in the data
directory or cannot read its settings. While helper and operator are both gone the 1 stays: Sentinel then prefers that pod,
also when another one has more data.

**A pod with data comes back while an empty pod is the master.** The switch is complete when a majority of the Sentinels
names the new master, or when that has keys of its own.

- Not complete: the pod with the data becomes the master. The empty one steps down first and copies from it. It had no
  keys, so nothing is lost.
- Not complete, but a pod loads or copies: the helper waits, because that pod can have data in a moment.
- Complete: the new master stays with what was written to it, **and the data of the pod that is back is lost**.
  `EmptyMasterTaken` is given.

A master that was emptied on purpose can get old data back in the same way: when no majority of the Sentinels names it, and a
replica that still has the old data lost its link, that replica becomes the master.

The helper looks at all pods directly before each command. Two small windows stay: the time between that look and the
command, 1 to 2 seconds, and a failover that a Sentinel runs already.

## Alarms

| Metric | Event | Meaning |
|---|---|---|
| | `StartGuardIgnored` | the option is on but has no effect, the set can lose its data as without it |
| `redisreplication_no_master` | `NoMaster` | no master for a minute, the set takes no writes |
| `redisreplication_empty_master_taken_total` | `EmptyMasterTaken` | an empty pod became the master, but the last master had data: that is lost, or the set was emptied on purpose; once for each such master |

The operator keeps what it saw in `status.startGuard`, so that `EmptyMasterTaken` also comes when the operator restarted, or
did not run, while the master changed. It compares the replication ids: a master that does not continue the history of the last
master with data gives the alarm, whether it was promoted or started as the master because all other pods were empty too.

- It does not come for a set that never had data.
- It can be missed when the first data was written after the last look of the operator.
- It also comes, without a loss, when the master changed twice or more between two looks of the operator, and when the pod
  with the data is back after the alarm, before the switch is complete.

`NoMaster` can also come at the first start of a set, when its pods need more than a minute.
