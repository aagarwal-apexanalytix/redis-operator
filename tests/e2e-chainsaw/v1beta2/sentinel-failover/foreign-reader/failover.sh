#!/usr/bin/env bash
# Changes the master four times through the sentinels, with a reader attached to the old master, and
# makes the operator look during each change. Fails when a sentinel names any master but the new one.
set -uo pipefail

ns=${NAMESPACE:?}
group=failover
rounds=4

sentinel() { kubectl -n "$ns" exec "redis-failover-sentinel-$1" -- redis-cli -p 26379 --raw sentinel "${@:2}" 2>/dev/null; }
named_by() { sentinel "$1" get-master-addr-by-name "$group" | head -1; }
info() { kubectl -n "$ns" exec "$1" -- redis-cli --raw info replication 2>/dev/null | tr -d '\r'; }
look() { kubectl -n "$ns" annotate redisreplication redis-failover "test/look=$(date +%s%N)" --overwrite >/dev/null; }
# pod_of prints the pod behind an address; sentinels that announce host names give <pod>.<service>...
pod_of() {
  case "$1" in redis-failover-*) echo "${1%%.*}" && return ;; esac
  kubectl -n "$ns" get pods -o jsonpath='{range .items[*]}{.status.podIP} {.metadata.name}{"\n"}{end}' | awk -v ip="$1" '$1 == ip {print $2}'
}

fail() {
  echo "FAILED: $*"
  for i in 0 1 2; do
    echo "sentinel-$i names $(named_by "$i")"
    echo "--- redis-failover-$i" && info "redis-failover-$i" | grep -E '^(role|slave[0-9]|master_host|connected_slaves)'
  done
  kubectl -n redis-operator-system logs deployment/redis-operator-redis-operator --all-containers --since=3m | grep "\"$ns\"" | grep -v '"level":"debug"' | tail -30
  exit 1
}

# agreed prints the master all three sentinels name, and fails when they differ.
agreed() {
  local a b c
  a=$(named_by 0) b=$(named_by 1) c=$(named_by 2)
  [ -n "$a" ] && [ "$a" = "$b" ] && [ "$b" = "$c" ] && echo "$a"
}

wait_for() {
  local what=$1 tries=$2
  shift 2
  for _ in $(seq "$tries"); do
    "$@" && return 0
    sleep 1
  done
  fail "timeout: $what"
}

reader_ip=$(kubectl -n "$ns" get pod reader -o jsonpath='{.status.podIP}')

settled() {
  old=$(agreed) || return 1
  old_pod=$(pod_of "$old")
  case "$old_pod" in redis-failover-[0-2]) ;; *) return 1 ;; esac
  local state
  state=$(info "$old_pod")
  grep -q '^connected_slaves:3' <<<"$state" && grep -q "ip=$reader_ip," <<<"$state"
}

started() { [ "$(sentinel 0 failover "$group")" = "OK" ]; }

changed() {
  look
  new=$(agreed) && [ "$new" != "$old" ]
}

for round in $(seq "$rounds"); do
  wait_for "master with two replicas and the reader" 120 settled
  wait_for "sentinel accepts the failover" 90 started
  wait_for "sentinels name a new master" 60 changed
  echo "round $round: $old_pod -> $(pod_of "$new")"
  end=$((SECONDS + 45))
  while [ "$SECONDS" -lt "$end" ]; do
    [ "$SECONDS" -lt $((end - 30)) ] && look
    for i in 0 1 2; do
      name=$(named_by "$i")
      [ -z "$name" ] || [ "$name" = "$new" ] || fail "round $round: sentinel-$i names $name ($(pod_of "$name")), the new master was $new"
    done
  done
  for i in 0 1 2; do
    want=slave
    [ "redis-failover-$i" = "$(pod_of "$new")" ] && want=master
    grep -q "^role:$want" <<<"$(info "redis-failover-$i")" || fail "round $round: redis-failover-$i is not $want"
  done
done
echo "ALL FAILOVERS KEPT"
