#!/bin/bash
# Entrypoint (jj-runner): run jj-cycle every JJ_INTERVAL seconds, forever; a failed cycle never ends the loop.
# `jj-runner --once` runs one cycle and exits with its code. Any other argument (the spec passes the image) is logged.
set -u
JJ_INTERVAL=${JJ_INTERVAL:-21600}
JJ_START_DELAY=${JJ_START_DELAY:-60}
JJ_CYCLE_TIMEOUT=${JJ_CYCLE_TIMEOUT:-5400}
JJ_CYCLE=${JJ_CYCLE:-/usr/local/bin/jj-cycle}

log() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) runner: $*"; }
for v in JJ_INTERVAL JJ_START_DELAY JJ_CYCLE_TIMEOUT; do
  [[ ${!v} =~ ^[0-9]+$ ]] || { log "$v must be an integer, got '${!v}'"; exit 1; }
done

child=
stop() {
  log "signal received, stopping"
  [ -z "$child" ] || kill "$child" 2> /dev/null
  exit 0
}
trap stop TERM INT

# run a command in the background and wait, so that a signal interrupts the wait at once
bg() { "$@" & child=$!; wait "$child"; local rc=$?; child=; return $rc; }

if [ "${1:-}" = --once ]; then
  rc=0; bg timeout "$JJ_CYCLE_TIMEOUT" "$JJ_CYCLE" || rc=$?
  exit "$rc"
fi

[ -z "${1:-}" ] || log "image $1 (from the spec's extra_entrypoint_args)"
log "interval ${JJ_INTERVAL}s, start delay ${JJ_START_DELAY}s, cycle timeout ${JJ_CYCLE_TIMEOUT}s"
log "settings: $(env | grep -E '^JJ_' | grep -v '^JJ_CYCLE=' | sort | tr '\n' ' ')"
bg sleep "$JJ_START_DELAY"
while :; do
  SECONDS=0
  log "cycle starts"
  rc=0; bg timeout "$JJ_CYCLE_TIMEOUT" "$JJ_CYCLE" || rc=$?
  log "cycle ended with exit code $rc"
  left=$((JJ_INTERVAL - SECONDS))
  if [ "$left" -gt 0 ]; then log "next cycle in ${left}s"; bg sleep "$left"; fi
done
