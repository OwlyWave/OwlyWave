#!/usr/bin/env bash
# Memory of the compute node started by risedev, for giant_epoch.slt.
#
# Usage: compute_memory.sh <command>
#   check <bytes>      the single compute node runs with --total-memory-bytes <bytes>
#   pid                prints the pid of the compute node
#   reset              resets the peak resident set size of the compute node (clear_refs 5)
#                      and prints its current resident set size in MiB
#   peak               prints the peak resident set size of the compute node in MiB
#   assert-peak <MiB>  fails if the peak resident set size is above <MiB>
#
# The pid of the compute node is saved in /tmp/rw_giant_epoch_compute.pid by `check`: the
# other commands fail if the compute node has another pid since then (it restarted).
set -euo pipefail
PID_FILE=/tmp/rw_giant_epoch_compute.pid

# The compute node processes: risedev runs `.risingwave/bin/risingwave/compute-node ...` (a
# link to the risingwave binary), the binary can also run as `risingwave compute-node ...`.
compute_pids() {
  local pid argv0 argv1
  for pid in $(ls /proc | grep -E '^[0-9]+$'); do
    # The first two arguments only: the shells and tmux that launch it have it further on.
    { IFS= read -r -d '' argv0 && IFS= read -r -d '' argv1; } 2>/dev/null <"/proc/$pid/cmdline" || continue
    case "$argv0 $argv1" in
      */compute-node\ * | */risingwave\ compute-node | risingwave\ compute-node) echo "$pid" ;;
    esac
  done
}

status_kb() {
  awk -v k="$2:" '$1 == k {print $2}' "/proc/$1/status"
}

saved_pid() {
  local pid
  pid=$(cat "$PID_FILE")
  if [[ "$(compute_pids)" != "$pid" ]]; then
    echo "the compute node is no longer pid $pid (now: $(compute_pids | tr '\n' ' ')): it restarted" >&2
    exit 1
  fi
  echo "$pid"
}

case "${1:-}" in
  check)
    pids=$(compute_pids)
    if [[ $(echo "$pids" | grep -c .) -ne 1 ]]; then
      echo "expected one compute node, found: ${pids:-none}" >&2
      exit 1
    fi
    if ! tr '\0' ' ' <"/proc/$pids/cmdline" | grep -q -- "--total-memory-bytes $2 "; then
      echo "the compute node does not run with --total-memory-bytes $2: start the risedev" \
        "profile alter-giant-epoch (scripts/selective_barriers/risedev-profiles.yml)" >&2
      exit 1
    fi
    echo "$pids" >"$PID_FILE"
    ;;
  pid)
    saved_pid
    ;;
  reset)
    pid=$(saved_pid)
    echo 5 >"/proc/$pid/clear_refs"
    echo $(($(status_kb "$pid" VmRSS) / 1024))
    ;;
  peak)
    pid=$(saved_pid)
    echo $(($(status_kb "$pid" VmHWM) / 1024))
    ;;
  assert-peak)
    pid=$(saved_pid)
    peak=$(($(status_kb "$pid" VmHWM) / 1024))
    echo "peak resident set size of the compute node: $peak MiB (limit $2 MiB)"
    if ((peak > $2)); then
      echo "the compute node used more than $2 MiB" >&2
      exit 1
    fi
    ;;
  *)
    sed -n '2,13p' "$0"
    exit 2
    ;;
esac
