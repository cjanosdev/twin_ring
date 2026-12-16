#!/usr/bin/env bash
# Run conclusive cache-flush trials for each strategy.
# The script supervises Docker Desktop locally: if the daemon stops, it opens
# Docker Desktop, waits for it to return, restores the baseline stack, and then
# retries. Inconclusive or aborted trials are recorded but do not count toward
# the requested number of conclusive trials.
set -uo pipefail

trial_target="${TR_CONCLUSIVE_TRIALS_PER_STRATEGY:-10}"
max_attempts="${TR_MAX_ATTEMPTS_PER_STRATEGY:-20}"
docker_recovery_secs="${TR_DOCKER_RECOVERY_SECS:-600}"
for value_name in trial_target max_attempts docker_recovery_secs; do
  value="${!value_name}"
  if ! [[ "$value" =~ ^[1-9][0-9]*$ ]]; then
    echo "$value_name must be a positive integer" >&2
    exit 2
  fi
done

export CACHE_NODE_MEMORY_LIMIT="${CACHE_NODE_MEMORY_LIMIT:-512m}"
export TR_SCENARIO="${TR_SCENARIO:-cache-flush}"
export TR_REGULAR_RPS="${TR_REGULAR_RPS:-5000}"
export TR_OVERLOAD_RPS="${TR_OVERLOAD_RPS:-11000}"
export TR_WARMUP_SECS="${TR_WARMUP_SECS:-120}"
export TR_WARMUP_START_RPS="${TR_WARMUP_START_RPS:-1000}"
export TR_WARMUP_RAMP_STEP_RPS="${TR_WARMUP_RAMP_STEP_RPS:-1000}"
export TR_WARMUP_RAMP_STEP_SECS="${TR_WARMUP_RAMP_STEP_SECS:-10}"
export TR_REGULAR_WORK_SECS="${TR_REGULAR_WORK_SECS:-300}"
export TR_BASELINE_WINDOW_SECS="${TR_BASELINE_WINDOW_SECS:-180}"
export TR_OVERLOAD_SECS="${TR_OVERLOAD_SECS:-180}"
export TR_OVERLOAD_RAMP_STEP_RPS="${TR_OVERLOAD_RAMP_STEP_RPS:-1000}"
export TR_OVERLOAD_RAMP_STEP_SECS="${TR_OVERLOAD_RAMP_STEP_SECS:-3}"
export TR_OBSERVE_SECS="${TR_OBSERVE_SECS:-600}"
export TR_ZIPF_EXPONENT="${TR_ZIPF_EXPONENT:-1.45}"
export TR_FAULT_ZIPF_EXPONENT="${TR_FAULT_ZIPF_EXPONENT:-0.01}"
export TR_FAULT_KEY_OFFSET="${TR_FAULT_KEY_OFFSET:-50000}"
export TR_KEY_DISTRIBUTION="${TR_KEY_DISTRIBUTION:-scrambled-zipf}"
export TR_SCRAMBLED_ZIPF_COMPONENTS="${TR_SCRAMBLED_ZIPF_COMPONENTS:-10}"

compose_file='docker/docker-compose-baseline.yml'

docker_available() {
  docker info >/dev/null 2>&1
}

stack_ready() {
  docker_available &&
    [[ -n "$(docker compose -f "$compose_file" ps -q cassandra 2>/dev/null)" ]]
}

ensure_stack() {
  if stack_ready; then
    return 0
  fi

  if ! docker_available; then
    echo 'Docker Desktop is unavailable; attempting to open it locally.' >&2
    open -gj -a Docker >/dev/null 2>&1 || true
    deadline=$((SECONDS + docker_recovery_secs))
    until docker_available; do
      if (( SECONDS >= deadline )); then
        echo "Docker Desktop did not return within ${docker_recovery_secs}s; stopping." >&2
        return 1
      fi
      sleep 10
    done
  fi

  echo 'Restoring the baseline stack after Docker interruption.' >&2
  if ! docker compose -f "$compose_file" up -d --wait; then
    echo 'The baseline stack did not become ready; stopping.' >&2
    return 1
  fi
  stack_ready
}

summary_from_log() {
  grep -Eo '/[^[:space:]]+_summary\.json' "$1" | tail -n 1 || true
}

summary_result() {
  python3 - "$1" <<'PY'
import json, sys
try:
    data = json.load(open(sys.argv[1]))
except Exception:
    print('missing\tmissing')
    raise SystemExit
print(f"{data.get('run_status', 'missing')}\t{data.get('outcome', 'missing')}")
PY
}

is_conclusive() {
  [[ "$1" == 'completed' && "$2" != 'inconclusive' && "$2" != 'missing' && "$2" != 'null' ]]
}

if ! ensure_stack; then
  exit 1
fi

batch_id="${TR_BATCH_ID:-cache-flush-replicates-$(date -u +%Y%m%dT%H%M%SZ)}"
batch_dir="experiment_results/batches/$batch_id"
mkdir -p "$batch_dir"
manifest="$batch_dir/manifest.csv"
settings="$batch_dir/settings.env"

{
  echo "batch_id=$batch_id"
  echo "conclusive_trials_per_strategy=$trial_target"
  echo "max_attempts_per_strategy=$max_attempts"
  echo "docker_recovery_secs=$docker_recovery_secs"
  env | LC_ALL=C sort | grep -E '^(CACHE_NODE_MEMORY_LIMIT|TR_)='
} > "$settings"
printf 'round,slot,strategy,attempt,started_at_utc,finished_at_utc,runner_status,summary_status,outcome,accepted,log,summary\n' > "$manifest"

# Use indexed arrays because macOS ships Bash 3.2, which has no associative arrays.
strategies=(lru dual-ring ttl-tiered combined leased)
accepted=(0 0 0 0 0)
attempts=(0 0 0 0 0)
round=1

while :; do
  all_done=true
  for ((index = 0; index < ${#strategies[@]}; index++)); do
    if (( accepted[index] < trial_target )); then
      all_done=false
      break
    fi
  done
  if [[ "$all_done" == true ]]; then
    break
  fi

  offset=$(((round - 1) % ${#strategies[@]}))
  for ((slot = 0; slot < ${#strategies[@]}; slot++)); do
    index=$(((offset + slot) % ${#strategies[@]}))
    strategy="${strategies[index]}"
    if (( accepted[index] >= trial_target )); then
      continue
    fi
    if (( attempts[index] >= max_attempts )); then
      echo "$strategy reached $max_attempts attempts without $trial_target conclusive trials; stopping." >&2
      exit 76
    fi
    if ! ensure_stack; then
      exit 75
    fi

    attempts[index]=$((attempts[index] + 1))
    attempt="${attempts[index]}"
    started_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    log="$batch_dir/round-$(printf '%02d' "$round")-slot-$(printf '%02d' "$((slot + 1))")-$strategy-attempt-$(printf '%02d' "$attempt").log"

    echo "=== round $round, slot $((slot + 1)): $strategy (attempt $attempt; accepted ${accepted[index]}/$trial_target) ==="
    if bash run_experiments.sh "$strategy" 2>&1 | tee "$log"; then
      runner_status=completed
    else
      runner_status=failed
    fi

    summary="$(summary_from_log "$log")"
    if [[ -n "$summary" && -f "$summary" ]]; then
      IFS=$'\t' read -r summary_status outcome <<EOF
$(summary_result "$summary")
EOF
    else
      summary_status=missing
      outcome=missing
    fi

    accepted_trial=no
    if is_conclusive "$summary_status" "$outcome"; then
      accepted[index]=$((accepted[index] + 1))
      accepted_trial=yes
    fi

    finished_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
      "$round" "$((slot + 1))" "$strategy" "$attempt" "$started_at" "$finished_at" \
      "$runner_status" "$summary_status" "$outcome" "$accepted_trial" "$log" "$summary" \
      >> "$manifest"

    if [[ "$accepted_trial" == no ]]; then
      echo "$strategy attempt $attempt was $summary_status/$outcome; it will not count toward the target." >&2
    fi

    # A failed or inconclusive run may be the result of a Docker interruption.
    # Restore the local stack before selecting the next trial.
    if ! stack_ready; then
      if ! ensure_stack; then
        exit 75
      fi
    fi
  done
  round=$((round + 1))
done

echo "Batch complete: $batch_dir"
for ((index = 0; index < ${#strategies[@]}; index++)); do
  echo "${strategies[index]}: ${accepted[index]} conclusive trials in ${attempts[index]} attempts"
done
