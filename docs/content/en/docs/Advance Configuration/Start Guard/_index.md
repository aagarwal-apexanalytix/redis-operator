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

- The init container image must contain this version of the operator, else the pods do not start. The chart has its own value for
  it, `redisOperator.initContainerImageTag`. Its default `v0.28.1` is the original project without the guard, so set it to the
  version of the operator that runs.
- Turning it on, and every change of `clusterSize` while it is on, changes the pod template.
- Do not change `clusterSize` while pods are held back from an update (`OnDelete`, a partition): held pods keep the old
  number and can take a part of the set for all of it. With `safeRollout` the operator renews them.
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
| nobody, and DNS says "no such name" for every other pod | it promotes itself; the cache starts empty | 10 minutes |
| nobody, and DNS still lists another pod, or does not answer | it gives an alarm and waits; **a person may have to act** | |

A pod that does not answer, while a majority of the Sentinels names it as the master and does not see it down, is not silent:
only the path between the two pods is broken. The wait starts again as long as that is so, no pod is promoted and no failover
is asked for. After a minute the log of the pod says so with an alarm. When the named pod answers, its own answer counts.

The times count from the last look that found a master, and the 10 minutes from the last answer of any other pod or Sentinel.
Time in which a pod gets no answer from anybody does not count; with a network that keeps dropping out the set can stay
without a master, `NoMaster` says it.

**A pod that sees nobody starts alone only when DNS says that there is no other pod.** DNS lists a pod while it is Ready. So an
address of another pod that does not answer means that this pod is probably cut off itself:

- Each address of another pod starts the 10 minutes again. At the end, and again directly before the promotion, DNS must say
  "no such name" for every other pod, in an own question about IPv4 and one about IPv6. A time-out, a refused connection or a
  server with a fault is not "no such name". Where DNS cannot answer about IPv6 at all, the pod waits for a person.
- When DNS gives no answer at all for more than 15 seconds, the 10 minutes start again at its first answer. The own name does
  not count, because it is in the hosts file.
- After a minute the log of the pod has an alarm that names the reason: the pods that DNS still lists, DNS that does not answer,
  or DNS that does not say of each other pod whether it exists.
- When the network or DNS is back, the pod copies from the master, or the set gets one master in the normal way.

What this means:

- In rare failures, for example a broken pod network, the set stays without a master until a person acts.
- When DNS is away for the whole set and all its pods restart, the set has no master until DNS is back.
- A small gap stays: a node that is cut off together with a DNS pod, at a moment when no other pod of the set was Ready. DNS there
  says "no such name", so the pod starts empty after 10 minutes. There can be two masters until the cut is over, and the writes
  to the one that the Sentinels do not name are lost.
- **Do not set `publishNotReadyAddresses` on the service of the pods.** DNS would go on listing a dead pod, and a pod that is left
  alone would never start.

While a parked Redis looks for its master without DNS, it hangs for 5 seconds at each try and answers for about 1 second in 6. The
helper waits up to 7 seconds for it. When the own Redis gives no answer at all for a minute, the log has an alarm of its own.

A helper writes its alarm again every 10 minutes while it goes on, and one line when there is none any more.

After a promotion the helper goes on until a majority of the Sentinels names the new master, also when they refuse at
first or are back only later.

A promoted pod with data has `replica-priority` 1 from shortly before its promotion until a majority names it, so that the
failover that announces it does not choose another pod. The helper waits up to 10 seconds until the Sentinels show the 1.
Directly before each request it reads the Sentinel that it asks: that one must see the pod as a master, must not show it with
priority 0, and must prefer it to all others that it can choose. Else it is not asked, however long that takes. When an empty
pod is promoted it keeps 100, and the other empty pods stay at 0. A copy of a master that the Sentinels do not name stays at 0
too, at most as long as the limit in the table: with all pods at 0 no Sentinel could ever choose one.

When no Sentinel fits, the new master stays without a name, and clients that ask the Sentinels find no master. The helper
looks again every 10 seconds and gives an alarm after a minute. The operator tells the Sentinels in its normal round.

A Sentinel can still move the new master to another pod by itself, when it never saw the priority 1. The guard cannot prevent
that. The same can happen when the new master drops out between the check and the request. What is lost then depends on the
other pod:

- It has its link to the new master and its copy is complete: lost are the writes that it had not received yet, and those
  that the old one still takes until the Sentinel makes it a replica. That is normally about 1 to 2 seconds of writes. In a
  test it was 0.8 seconds and 5 confirmed writes. It takes longer when the Sentinel does not reach the old one: there is no
  fixed limit.
- It still copies, or has no link: everything written since the promotion is lost.

In a set of four or more pods the helper of another pod can take the 1 back while a promotion runs, when that takes longer
than the 30 seconds between two helpers. The check before each request holds then too: the new master stays without a name.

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

## A rolling update can lose data

**A normal rolling update of a set without storage can lose writes, or the whole cache. That is so with and without the
guard.** In three tests without it writes were lost each time, and once the whole cache. In three tests with it writes were lost
once. The guard keeps an empty pod from becoming the master beside a pod with data, it does not make the rolling update safe.

Kubernetes deletes the next pod as soon as the one before is Ready. At that moment the Sentinels can still see the renewed pod
as down. When the next pod is the master, the Sentinels choose a new one, and their order to the renewed pod to copy from it can
get lost. It is repeated only some seconds later. Until then the new master can be the only pod with the data, and the
rolling update deletes that one next.

Everything that changes the pod template starts such an update:

- a new image, other resources, a changed annotation, turning `startGuard` on or off, a changed redis configuration;
- **every write to a Secret that the set uses** for its password, TLS or ACL, also when only a label of the Secret changes: the
  template holds the resource version of these Secrets;
- a new version of the operator, when it writes the template differently.

The safe way is by hand, **copies first, the master last, and wait for each pod**. It has two conditions:

- **The new template must have the guard on.** Turning the guard on in this way is fine. Without the guard each renewed pod starts
  as an empty master beside the pod with the data, in tests for 8 to 36 seconds. Clients that use the plain service of the pods or
  the name of a pod can write to it, and those writes are lost, also with copies first. When a set stays without the guard, or
  the guard is **turned off again**, stop such clients first. Clients that ask the Sentinels for the master lost nothing when the
  guard was turned off in this way in a test.
- **Do not use it for a changed password.** A renewed pod has the new password and the old master the old one, so the copy cannot
  log in and gets no data. Both passwords must work at the same time first, on all running pods and Sentinels. That way is not
  tested.

1. Before the change set `spec.kubernetesConfig.updateStrategy.type` of the `RedisReplication` to `OnDelete`. Check that the
   StatefulSet has it too. Then make the change. No pod restarts.
2. Ask every Sentinel for the master. All must name the same pod.
3. Delete one copy. Wait until it is Ready **and** all Sentinels see it without `s_down`, **and** it says
   `master_link_status:up` and `master_sync_in_progress:0`, **and** it has the keys. Only then delete the next copy.
4. When all copies are renewed: ask one Sentinel for `SENTINEL FAILOVER`. Wait until all Sentinels name the new master, and
   every other pod, also the old master, follows it with the link up.
   When the set has its Sentinels in `spec.sentinel`, the operator moves the service of the master only when all pods are
   renewed. Writes through that service are refused until step 5 is done, so do not wait longer than these checks need. With a
   separate `RedisSentinel` the service follows by itself.
5. Delete the old master as the last one, and wait for it as in step 3.
6. Check that **every** pod has the new template: its label `controller-revision-hash` must be the same as
   `status.updateRevision` of the StatefulSet. Only then set the update strategy back, and no pod restarts. When one pod was
   missed, setting it back starts the very update that this section warns of.

If one of these points does not come true, stop and delete no further pod. The failover of step 4 is a short break for the
clients, and writes that no copy had received yet can be lost. For a node drain the same holds: one pod of the set at a time.

## Let the operator renew the pods

`spec.startGuard.safeRollout: true` lets the operator do these steps itself after each change of the pod template. It is off by
default. Kubernetes then renews no pod on its own (`OnDelete`), and the operator deletes one pod at a time: copies first, the
master last. Before each delete all of this must be true:

- the set has all its pods, each one is Ready, and the service of the master leads to the master only;
- a majority of the configured Sentinels names the same master, none that answers is in tilt or contradicts, and each one that
  answers sees every copy up and has reached its present process;
- every copy has its link, recent news from the master, and is at most 1 MB behind it.

A copy that is broken for a minute is renewed first, when the master has the data or when it is proven that no pod has any. After the first renewed pod that
does not get well the operator stops.

When only the master is old, the operator asks one Sentinel for a failover, after two looks in which every copy was at most 64 KB
behind. **Writes that no copy had received at that moment can still be lost.** The old master is renewed as a copy.

When something is not true the operator waits. Nothing is lost by that, and after five minutes the alarm `RolloutWaiting` has the
reason. It does not have to be a fault of the set:

- `clusterSize` was changed: the set first gets all its pods, then the old ones are renewed, because the size is in the template.
  While a pod is broken no other one is renewed.
- The password or the CA in a Secret was changed: old and new pods do not reach each other. The safe rollout cannot do that
  change. Put the old value back, or plan it with a loss of the data.
- The Sentinels are being renewed: that comes first.
- Two failovers did not move the master. The operator asks for no further one. Find the reason, then ask one Sentinel yourself
  for `SENTINEL FAILOVER`; the rollout goes on when the master has moved.

It needs a working `startGuard` and a `RedisSentinel` of its own. A set with `spec.sentinel` or with its own `updateStrategy` does
not get it, `SafeRolloutIgnored` says so. After the option is turned off the pods stay held until each one has the same template.

**Before you go back to an operator without this option**, set `spec.kubernetesConfig.updateStrategy.type: OnDelete` in each such
set and check it in the `StatefulSet`. The older operator writes the strategy of the set again, and without that it starts a normal
rolling update in every set at once. The same holds when you remove the option while an older operator runs. Renew the pods by hand
as above until the newer operator is back.

## Alarms

| Metric | Event | Meaning |
|---|---|---|
| | `StartGuardIgnored` | the option is on but has no effect, the set can lose its data as without it |
| `redisreplication_no_master` | `NoMaster` | no master for a minute, the set takes no writes |
| `redisreplication_empty_master_taken_total` | `EmptyMasterTaken` | an empty pod became the master, but the last master had data: that is lost, or the set was emptied on purpose; once for each such master |
| | `SafeRolloutIgnored` | `safeRollout` is on but has no effect, the event says why |
| `redisreplication_rollout_waiting` | `RolloutWaiting` | the safe rollout did not go on for five minutes, or two failovers did not move the master |
| | `RolloutHeld` | `safeRollout` was turned off while a pod still has an older template, no pod is renewed |

The operator keeps what it saw in `status.startGuard`, so that `EmptyMasterTaken` also comes when the operator restarted, or
did not run, while the master changed. It compares the replication ids: a master that does not continue the history of the last
master with data gives the alarm, whether it was promoted or started as the master because all other pods were empty too.

- It does not come for a set that never had data.
- It can be missed when the first data was written after the last look of the operator.
- It also comes, without a loss, when the master changed twice or more between two looks of the operator, and when the pod
  with the data is back after the alarm, before the switch is complete.
- It also comes for a second master that a person made by hand. The data of the old master is then not lost, although the text of
  the alarm says so.

`NoMaster` can also come at the first start of a set, when its pods need more than a minute.

The log of a pod can say "the Sentinels do not name the master", although they do. That alarm also comes when the Sentinels refuse
the login of the guard, so check `sentinelPasswordSecret` first. After a change of that password renew one pod, look in its log
for "this pod has its place in the set, done", and only then go on.

After a cut of two Sentinels from the rest is over, they can start one failover that nobody needs. There are then two masters for
about 11 seconds, and writes to the old one are lost for clients that do not ask the Sentinels.

## A replica that does not belong to the set

The operator also says when the Sentinels list a replica that is no pod of the set. This does not need `startGuard`. The
operator only reports it and changes nothing. The event comes when the list changes:

| Metric | Event | Meaning |
|---|---|---|
| `redissentinel_unexpected_replicas` | `UnexpectedReplica` (warning) | it does not belong to the set and is still connected or listed, or it leads, or a Sentinel can promote it; a person has to look |
| `redissentinel_unmanaged_replicas` | `UnmanagedReplica` | the operator does not manage it and no Sentinel promotes it, such as an own reader with `replica-priority 0` |

## When a pod waits for a person

The alarm "DNS still lists other cache pods" means that the pod is probably cut off. Use `kubectl exec`: it does not need the pod
network. Give passwords through the environment (`REDISCLI_AUTH`), never in the command line.

1. **Delete and restart no pod.** The set has no storage, a pod that is deleted loses its data for good.
2. Look at the nodes, at where the pods run, at DNS, and at changed network rules.
3. Ask every pod on its own for its role and its number of keys (`ROLE`, `DBSIZE`), and every Sentinel which master it names.
   Without DNS Redis can hang for 5 of 6 seconds, so try several times.
4. **If another pod is a master or has keys, do not promote the waiting pod.** Repair the network or DNS, then it joins by itself.
5. A pod that cannot be read counts as a master with data that still takes writes. Repair its node, or make sure that the node is
   really switched off. `NotReady` is no proof.
6. Only when every other pod is proven to be empty or not running, and the repair takes too long: choose **one** pod, never two,
   and run in it first `CONFIG SET replica-priority 100`, then `REPLICAOF NO ONE`. The cache starts empty.
7. Check that there is one master, that a majority of the Sentinels names it, that the others follow it and that the alarm is over.
   The helper of that pod tells the Sentinels, do not ask them for a failover by hand.
8. When the network is back, look again for a second master. The Sentinels make the one that they do not name a replica, and its
   writes are lost.
