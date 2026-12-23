#!/bin/bash
# Cluster gates of the balancer cycle, ported from the Ansible playbook's "cluster gates" task.
# Prints "ok", "ok, not balanced because ...: <pools>" or "skipped: <reason>" as the last line; before it
# optionally "only-poolid=<ids>". Exit 0 for ok and skipped; nonzero when a ceph command fails.
# Env: JJ_MAX_PENDING (default 50), JJ_ALLOW_DEGRADED (default false), JJ_EXTRA_ARGS.
set -euo pipefail
JJ_MAX_PENDING=${JJ_MAX_PENDING:-50}
[[ $JJ_MAX_PENDING =~ ^[0-9]+$ ]] || { echo "JJ_MAX_PENDING must be an integer >= 0, got '$JJ_MAX_PENDING'" >&2; exit 1; }
skip() { echo "skipped: $1"; exit 0; }
# an osd-disk move between its stop and its end: the ticket (config-key osd-disk/move/osd.N) carries pause.balance.
# The move waits for all PGs to be clean and pins cluster-wide; upmaps added meanwhile would be undone by its pin.
keys=$(ceph config-key ls | jq -r '.[] | select(startswith("osd-disk/move/"))')
for key in $keys; do
  rc=0
  t=$(ceph config-key get "$key" 2> /dev/null) || rc=$?
  [ "$rc" -ne 2 ] || continue  # ENOENT: removed since the listing
  [ "$rc" -eq 0 ] || { echo "cannot read config-key $key (ceph exit $rc)" >&2; exit 1; }
  p=$(jq -r '.pause.balance // false' <<< "$t" 2> /dev/null) || p=true  # an unreadable ticket: stay out of the way
  [ "$p" != true ] || skip "osd-disk move in progress ($key, phase $(jq -r '.phase? // "?"' <<< "$t" 2> /dev/null || echo '?'))"
done
# pg stat: the by-state list is under pg_summary on current releases, at the top level on older ones
pg_states=$(ceph pg stat -f json | jq -c '(.pg_summary // .).num_pg_by_state')
# PGs with a state (the name is the states joined by +) matching the regex $1
count_pgs() { jq --arg re "$1" '[.[] | select(.name | split("+") | any(test($re))) | .num] | add // 0' <<< "$pg_states"; }
n=$(count_pgs '^(peering|activating|down|incomplete|stale|unknown|peered|premerge)$')
[ "$n" -eq 0 ] || skip "$n PGs peering, activating, down, incomplete, stale, unknown, peered or premerge"
n=$(ceph osd tree down -f json | jq '[.nodes[] | select(.type == "osd")] | length')
[ "$n" -eq 0 ] || skip "$n OSDs down"
dump=$(ceph osd dump -f json)
n=$(jq '[(.crush_node_flags // {}) | to_entries[] | select(.value | length > 0)] | length' <<< "$dump")
[ "$n" -eq 0 ] || skip "$n crush nodes carry noout or another node flag (host maintenance)"
# cluster-wide flags that pause data movement; the global noout is not among them
flags=$(jq -r '.flags' <<< "$dump")
for f in norebalance nobackfill norecover; do
  case ",$flags," in *",$f,"*) skip "$f is set" ;; esac
done
# a merge in flight: the mgr has set pg_num_pending, the OSDs have not finished
n=$(jq -r '[.pools[] | select((.pg_num_pending // .pg_num) != .pg_num) | .pool_name] | join(", ")' <<< "$dump")
[ -z "$n" ] || skip "PG merge in flight in pool $n"
if [ "${JJ_ALLOW_DEGRADED:-false}" != true ]; then
  n=$(count_pgs '^(degraded|undersized)$')
  [ "$n" -eq 0 ] || skip "$n PGs degraded or undersized"
fi
n=$(count_pgs '^(backfilling|backfill_wait|recovering|recovery_wait)$')
[ "$n" -le "$JJ_MAX_PENDING" ] || skip "$n PGs moving, more than $JJ_MAX_PENDING"
# pools that change pg_num or pgp_num are left out; the id list of the others goes first, the last line says ok
defs='def changing: ((.pg_num_target // .pg_num) != .pg_num) or ((.pg_placement_num_target // .pg_placement_num) != .pg_placement_num);'
changing=$(jq -r "$defs"' [.pools[] | select(changing) | "\(.pool_name) (\(.pool))"] | join(", ")' <<< "$dump")
if [ -n "$changing" ]; then
  case "${JJ_EXTRA_ARGS:-}" in
    *--only-pool*) skip "pools change pg_num or pgp_num ($changing) and JJ_EXTRA_ARGS has --only-pool, which would override the exclusion" ;;
  esac
  ids=$(jq -r "$defs"' [.pools[] | select(changing | not) | .pool] | sort | join(",")' <<< "$dump")
  [ -n "$ids" ] || skip "all pools change pg_num or pgp_num ($changing)"
  echo "only-poolid=$ids"
  echo "ok, not balanced because they change pg_num or pgp_num: $changing"
else
  echo ok
fi
