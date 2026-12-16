#!/usr/bin/env bash
# Run repeated experiments on the VMs, unattended.
#   REPEATS=3 bash scripts/vm/run_batch_vm.sh [strategies...]   (default: all five)
# The scenario and workload come from TR_* variables, exactly as for
# run_experiments_vm.sh. Start it so it survives logging out, e.g.:
#   nohup env TR_SCENARIO=node-outage ... REPEATS=3 bash scripts/vm/run_batch_vm.sh \
#     > ~/batch.out 2>&1 &
#
# Strategy order rotates every round (round 1: A B C D E, round 2: B C D E A, ...)
# so slow drift over the night does not favour one strategy. A failed or
# inconclusive run is recorded and the batch continues. Every run's console
# output and a manifest.csv go to experiment_results/batches/<batch id>/.
set -uo pipefail

cd "$(dirname "$0")/../.."
REPEATS=${REPEATS:-3}
PAUSE_SECS=${BATCH_PAUSE_SECS:-60}
ALL=(lru dual-ring ttl-tiered leased combined)
STRATEGIES=("${@:-${ALL[@]}}")
for s in "${STRATEGIES[@]}"; do
  case "$s" in lru|dual-ring|ttl-tiered|leased|combined) ;;
    *) echo "unknown strategy: $s" >&2; exit 2 ;;
  esac
done
[[ "$REPEATS" =~ ^[1-9][0-9]*$ ]] || { echo "REPEATS must be a positive integer" >&2; exit 2; }

batch_id="vm-${TR_SCENARIO:-overload}-$(date +%Y%m%dT%H%M%S)"
dir="experiment_results/batches/$batch_id"
mkdir -p "$dir"
env | grep '^TR_' | sort > "$dir/settings.env"
{ echo "repeats=$REPEATS"; echo "strategies=${STRATEGIES[*]}"; echo "git=$(git rev-parse HEAD)"; } >> "$dir/settings.env"
echo "round,slot,strategy,started,finished,exit_status,run_status,outcome,time_to_recovery_secs,results" > "$dir/manifest.csv"

n=${#STRATEGIES[@]}
total=$((REPEATS * n))
echo "Batch $batch_id: $REPEATS round(s) × $n strategies = $total runs. Folder: $dir"

run=0
for ((round = 1; round <= REPEATS; round++)); do
  for ((slot = 0; slot < n; slot++)); do
    strategy=${STRATEGIES[$(((slot + round - 1) % n))]}
    run=$((run + 1))
    log="$dir/round-$(printf %02d $round)-slot-$(printf %02d $((slot + 1)))-$strategy.log"
    started=$(date -Iseconds)
    echo "[$started] run $run/$total: round $round, $strategy"

    bash scripts/vm/run_experiments_vm.sh "$strategy" > "$log" 2>&1
    status=$?

    csv=$(grep -o 'experiment_results/runs/[^ ]*\.csv' "$log" | head -1 || true)
    summary=${csv%.csv}_summary.json
    if [[ -n "$csv" && -f "$summary" ]]; then
      read -r run_status outcome ttr < <(python3 -c '
import json, sys
s = json.load(open(sys.argv[1]))
print(s.get("run_status", "unknown"), s.get("outcome", "unknown"), s.get("time_to_recovery_secs"))' "$summary")
    else
      run_status=missing; outcome=missing; ttr=None
    fi
    echo "$round,$((slot + 1)),$strategy,$started,$(date -Iseconds),$status,$run_status,$outcome,$ttr,$csv" >> "$dir/manifest.csv"
    echo "   → $run_status / $outcome (recovery ${ttr}s); log $log"

    ((run < total)) && sleep "$PAUSE_SECS"   # let Cassandra settle between runs
  done
done
echo "Batch done: $dir/manifest.csv"
echo "Analyse with: python3 scripts/analyze_runs.py --batch $dir"
