#!/usr/bin/env bash
# Diagnostic, not a results run: compare the runner's shared HTTP client with
# one client per cache node, on the same LRU node-outage workload, in the order
# shared, per-node, shared, per-node. Each run goes healthy -> outage -> restart.
#
# Per run it keeps: the experiment log and summary, vmstat (runner CPU/memory),
# TCP connection counts to each cache node by state, and two CPU profiles with
# call stacks (20 s in regular work, 30 s in the outage).
#
# Both variants are built with frame pointers so perf can show who called a
# function. That changes the binaries slightly, so these runs are diagnostic only.
#
# Run on workloadgen1:  bash scripts/vm/compare_http_clients.sh
set -uo pipefail
cd "$(dirname "$0")/../.."

OUT="experiment_results/diagnostics/http-client-$(date +%Y%m%dT%H%M%S)"
mkdir -p "$OUT"
export RUSTFLAGS="-C force-frame-pointers=yes"

# The workload of the runs that failed (lru_node-outage_213355 and later).
export TR_SCENARIO=node-outage TR_OUTAGE_NODE=1 TR_OUTAGE_SECS=60 TR_OUTAGE_PRIMARY_FRACTION=1.0
export TR_REGULAR_RPS=20000 TR_OVERLOAD_RPS=25000
export TR_WARMUP_SECS=60 TR_WARMUP_START_RPS=2000 TR_WARMUP_RAMP_STEP_RPS=2000 TR_WARMUP_RAMP_STEP_SECS=5
export TR_REGULAR_WORK_SECS=90 TR_BASELINE_WINDOW_SECS=60 TR_OVERLOAD_SECS=30
export TR_OVERLOAD_RAMP_STEP_RPS=1000 TR_OVERLOAD_RAMP_STEP_SECS=3 TR_OBSERVE_SECS=180
export TR_ZIPF_EXPONENT=1.45 TR_KEY_DISTRIBUTION=scrambled-zipf TR_SCRAMBLED_ZIPF_COMPONENTS=10
env | grep '^TR_' | sort > "$OUT/settings.env"
echo "RUSTFLAGS=$RUSTFLAGS" >> "$OUT/settings.env"
git rev-parse HEAD > "$OUT/git_revision"

wait_for() {  # wait until the log shows $2, or the run ends
  until grep -q "$2" "$1" 2>/dev/null || ! kill -0 "$3" 2>/dev/null; do sleep 2; done
}

for run in 1 2 3 4; do
  if (( run % 2 == 1 )); then mode=shared; else mode=per-node; fi
  tag="$run-$mode"
  echo "=== run $tag ($(date +%T))"

  vmstat -t 2 > "$OUT/$tag.vmstat" 2>&1 & VMSTAT=$!
  # Every 2 s: connections to each cache node, by TCP state (e.g. ESTAB, SYN-SENT).
  ( while true; do
      echo "$(date +%T) $(ss -tanH '( dport = :8001 or dport = :8002 or dport = :8003 )' \
        | awk '{split($5,a,":"); c[a[1]"/"$1]++} END{for(k in c) printf "%s=%d ", k, c[k]}')"
      sleep 2
    done ) > "$OUT/$tag.conns" 2>&1 & CONNS=$!

  TR_HTTP_CLIENT=$mode bash scripts/vm/run_experiments_vm.sh lru > "$OUT/$tag.log" 2>&1 &
  RUN=$!

  wait_for "$OUT/$tag.log" 'REGULAR WORK' "$RUN"; sleep 20
  if pid=$(pgrep -x exp); then
    sudo perf record -g -F 199 -p "$pid" -o "$OUT/$tag.regular.perf" -- sleep 20 >/dev/null 2>&1
  fi
  wait_for "$OUT/$tag.log" 'NODE OUTAGE' "$RUN"; sleep 10
  if pid=$(pgrep -x exp); then
    sudo perf record -g -F 199 -p "$pid" -o "$OUT/$tag.outage.perf" -- sleep 30 >/dev/null 2>&1
  fi

  wait "$RUN"
  kill "$VMSTAT" "$CONNS" 2>/dev/null
  results=$(grep -o 'experiment_results/runs/[^{]*' "$OUT/$tag.log" | tail -1)
  echo "$tag,$mode,$results" >> "$OUT/manifest.csv"
  echo "    results: ${results:-none}"
  (( run < 4 )) && sleep 60
done

sudo chown "$USER" "$OUT"/*.perf 2>/dev/null
echo "Done: $OUT"
echo "Report: python3 scripts/vm/compare_http_clients_report.py $OUT"
