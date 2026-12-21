#!/bin/bash
# One balance cycle (installed as jj-cycle): mode key, leader check, cluster gates, balancer run, validation, apply.
# Ported from the Ansible playbook ceph-balance.yml; see container/README.md for the settings.
set -euo pipefail

JJ_MAX_PG_MOVES=${JJ_MAX_PG_MOVES:-500}
JJ_MAX_MOVE_ATTEMPTS=${JJ_MAX_MOVE_ATTEMPTS:-100}
JJ_EXTRA_ARGS=${JJ_EXTRA_ARGS:-}
JJ_ALLOW_DEGRADED=${JJ_ALLOW_DEGRADED:-false}
JJ_MAX_PENDING=${JJ_MAX_PENDING:-50}
JJ_BALANCE_TIMEOUT=${JJ_BALANCE_TIMEOUT:-3600}
JJ_STATE_DIR=${JJ_STATE_DIR:-/var/lib/ceph-balancer}
JJ_KEEP_RUNS=${JJ_KEEP_RUNS:-200}
JJ_SCRIPT=${JJ_SCRIPT:-/usr/local/lib/ceph-balancer/placementoptimizer.py}
JJ_GATES=${JJ_GATES:-/usr/local/lib/ceph-balancer/gates.sh}
JJ_MODE_KEY=${JJ_MODE_KEY:-lhns/ceph-balancer/mode}
JJ_HOSTNAME_FILE=${JJ_HOSTNAME_FILE:-/run/host/hostname}
JJ_HOST=${JJ_HOST:-}
JJ_LEADER=${JJ_LEADER:-active-mgr}
export JJ_EXTRA_ARGS JJ_ALLOW_DEGRADED JJ_MAX_PENDING

log() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*"; }
die() { log "error: $*"; exit 1; }

for v in JJ_MAX_PG_MOVES JJ_MAX_MOVE_ATTEMPTS JJ_BALANCE_TIMEOUT; do
  [[ ${!v} =~ ^[0-9]+$ ]] && [ "${!v}" -gt 0 ] || die "$v must be an integer > 0, got '${!v}'"
done
for v in JJ_MAX_PENDING JJ_KEEP_RUNS; do
  [[ ${!v} =~ ^[0-9]+$ ]] || die "$v must be an integer >= 0, got '${!v}'"
done
case "$JJ_LEADER" in active-mgr | always) ;; *) die "JJ_LEADER must be active-mgr or always, got '$JJ_LEADER'" ;; esac

# the lock lives in the runs directory: the only place besides /tmp the container user can write
runs="$JJ_STATE_DIR/runs"
mkdir -p "$runs"
exec 9> "$runs/.lock"
# exit 99 = lock held; any other flock failure is a real error
flock -n -E 99 9 || { [ $? -eq 99 ] && { log "skipped: another cycle holds the lock ($runs/.lock)"; exit 0; }; exit 1; }

# newest JJ_KEEP_RUNS runs; a run is the .upmaps/.log/.time files with one timestamp name
prune() {
  local b
  # shellcheck disable=SC2010
  ls -1 "$runs" | grep -E '^[0-9]{8}T[0-9]{6}Z\.' | sed 's/\..*//' | sort -u | sort -r | tail -n +$((JJ_KEEP_RUNS + 1)) |
    while IFS= read -r b; do rm -f -- "$runs/$b".*; done
}
trap 'prune || true' EXIT

# sets MODE to apply, dry-run or pause; returns 1 when the key cannot be read
read_mode() {
  local out rc=0
  out=$(ceph config-key get "$JJ_MODE_KEY" 2> /dev/null) || rc=$?
  if [ "$rc" -eq 2 ]; then MODE=dry-run; return 0; fi  # ENOENT: no key, the safe default
  if [ "$rc" -ne 0 ]; then log "error: cannot read config-key $JJ_MODE_KEY (ceph exit $rc)"; return 1; fi
  out=$(tr -d '[:space:]' <<< "$out")
  case "$out" in
    apply | dry-run | pause) MODE=$out ;;
    *) log "error: $JJ_MODE_KEY has the unknown value '$out', treated as pause"; MODE=pause ;;
  esac
}

short() { local h=${1//[[:space:]]/}; echo "${h%%.*}"; }

# returns 0 leader, 1 not the leader (reason in LEADER_WHY), 2 error
check_leader() {
  local me active host
  [ "$JJ_LEADER" = always ] && return 0
  if [ -n "$JJ_HOST" ]; then me=$(short "$JJ_HOST")
  else
    [ -r "$JJ_HOSTNAME_FILE" ] || { log "error: cannot read $JJ_HOSTNAME_FILE and JJ_HOST is not set"; return 2; }
    me=$(short "$(head -n1 "$JJ_HOSTNAME_FILE")")
  fi
  [ -n "$me" ] || { log "error: empty host name"; return 2; }
  active=$(ceph mgr stat -f json | jq -r '.active_name // ""') || { log "error: ceph mgr stat failed"; return 2; }
  if [ -z "$active" ]; then LEADER_WHY="no active mgr"; return 1; fi
  host=$(ceph mgr metadata "$active" -f json | jq -r '.hostname // ""') || { log "error: ceph mgr metadata $active failed"; return 2; }
  host=$(short "$host")
  if [ "$host" != "$me" ]; then LEADER_WHY="not the leader (active mgr $active runs on $host, this is $me)"; return 1; fi
  return 0
}

# mode, then leader; exits 0 with a skip line, 1 on errors
LEADER_WHY=""
read_mode || exit 1
if [ "$MODE" = pause ]; then log "skipped: paused ($JJ_MODE_KEY=pause)"; exit 0; fi
rc=0; check_leader || rc=$?
[ "$rc" -ne 2 ] || exit 1
if [ "$rc" -eq 1 ]; then log "skipped: $LEADER_WHY"; exit 0; fi
mode0=$MODE
log "mode $MODE"

gates=$("$JJ_GATES") || die "cluster gates failed"
grep -v '^only-poolid=' <<< "$gates" | while IFS= read -r l; do log "gates: $l"; done || true
last=$(tail -n 1 <<< "$gates")
[[ $last == ok* ]] || exit 0
only_poolid=$(grep '^only-poolid=' <<< "$gates" | head -n 1 | sed 's/^only-poolid=//' || true)

base="$runs/$(date -u +%Y%m%dT%H%M%SZ)"
cmd=(timeout "$JJ_BALANCE_TIMEOUT")
if [ -x /usr/bin/time ]; then cmd+=(/usr/bin/time -f 'balance: %e s wall, %U s user, peak RSS %M KiB' -o "$base.time"); fi
cmd+=(python3 "$JJ_SCRIPT" -v balance --max-pg-moves "$JJ_MAX_PG_MOVES" --max-move-attempts="$JJ_MAX_MOVE_ATTEMPTS"
  --ignore-ideal-pgcounts all --osdused delta --ignore-pgsize-toolarge --skip-down-osds)
[ -z "$only_poolid" ] || cmd+=(--only-poolid "$only_poolid")
# JJ_EXTRA_ARGS is split into words on purpose, as in the playbook (read -a: no glob expansion)
read -ra extra <<< "$JJ_EXTRA_ARGS"
cmd+=("${extra[@]}")
log "balancing, output in $base.upmaps and $base.log"
# While PGs move the osdmap changes constantly and the gathering of a consistent state ("safe gather") can fail with
# this error. A new attempt gathers again; the script never runs unsafe. Any other failure ends the cycle.
epoch_err='Cluster osdmap epoch changed during information gathering'
for attempt in 1 2 3 4 5; do
  rc=0
  "${cmd[@]}" > "$base.upmaps" 2> "$base.log" || rc=$?
  { [ "$rc" -ne 0 ] && grep -q "$epoch_err" "$base.log" && [ "$attempt" -lt 5 ]; } || break
  log "attempt $attempt: the osdmap changed while gathering the cluster state, trying again in 20 s"
  sleep 20
done
[ ! -s "$base.time" ] || log "$(tail -n 1 "$base.time")"
if [ "$rc" -ne 0 ]; then
  [ "$rc" -ne 124 ] || log "the balancer ran into the timeout of $JJ_BALANCE_TIMEOUT s"
  log "balancer failed (exit $rc), end of $base.log:"; tail -n 30 "$base.log"; exit 1
fi

bad=$(grep -Ev '^$|^ceph osd (pg-upmap-items [0-9]+\.[0-9a-f]+( [0-9]+ [0-9]+)+|rm-pg-upmap-items [0-9]+\.[0-9a-f]+)$' "$base.upmaps" || true)
if [ -n "$bad" ]; then log "unexpected balancer output in $base.upmaps, nothing applied:"; echo "$bad"; exit 1; fi
total=$(grep -c . "$base.upmaps" || true)
if [ "$total" -le 50 ]; then cat "$base.upmaps"; else log "$total upmap commands, see $base.upmaps"; fi

# the mode or the active mgr may have changed during the run, which can take long
why=""
read_mode || exit 1
rc=0; check_leader || rc=$?
[ "$rc" -ne 2 ] || exit 1
if [ "$MODE" != apply ]; then
  [ "$mode0" != apply ] || why="mode changed to $MODE during the cycle"
elif [ "$rc" -eq 1 ]; then why="$LEADER_WHY"; fi
if [ "$MODE" != apply ] || [ "$rc" -ne 0 ]; then
  log "dry run: $total upmap commands not applied ($base.upmaps)${why:+ ($why)}"
  exit 0
fi
n=0
while IFS= read -r line; do
  [ -n "$line" ] || continue
  # the line is validated above, word splitting is the point; </dev/null: keep the loop's input to ourselves
  # shellcheck disable=SC2086
  ceph ${line#ceph } < /dev/null > /dev/null || { log "failed after $n of $total: $line"; exit 1; }
  n=$((n + 1))
done < "$base.upmaps"
log "applied $n of $total upmap commands ($base.upmaps)"
