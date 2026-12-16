#!/usr/bin/env bash
# Run TwinRing experiments on the five UNH cyber-cluster VMs.
#   bash scripts/vm/run_experiments_vm.sh                 # all five strategies
#   bash scripts/vm/run_experiments_vm.sh lru dual-ring   # a subset
# Run on workloadgen1 from anywhere in the repository. Experiment settings come
# from TR_* environment variables exactly as with run_experiments.sh; this
# script only supplies the VM addresses. The local Docker workflow
# (run_experiments.sh, docker/) is unaffected.
#
# For each strategy: select it on the cache VMs (fresh, empty caches), run the
# experiment client natively here, and record the deployment (git revision,
# toolchain, kernels, Cassandra version and settings, node binary checksums,
# TR_* settings) in <run>_deployment.json beside the results.
set -euo pipefail

cd "$(dirname "$0")/../.."
source scripts/vm/cluster.env
SSH=(ssh -o BatchMode=yes -i "$SSH_KEY")

ALL_STRATEGIES=(lru dual-ring ttl-tiered leased combined)
STRATEGIES=("${@:-${ALL_STRATEGIES[@]}}")
for s in "${STRATEGIES[@]}"; do
  case "$s" in lru|dual-ring|ttl-tiered|leased|combined) ;;
    *) echo "unknown strategy: $s" >&2; exit 2 ;;
  esac
done

echo "== Building release binaries"
cargo build --release -p twin_ring_node -p twin_ring_exp --bins 2>&1 | grep -E "^(error|warning)|Finished" || true
[[ -x target/release/exp ]] || { echo "build failed" >&2; exit 1; }

echo "== Installing the node binary on the cache VMs (same revision as the client)"
bash scripts/vm/install_cache_nodes.sh | grep -E "^(Binary|==)|strategy=" || true

echo "== Control API"
bash scripts/vm/control_api.sh start

# The client opens thousands of connections; the default soft limit is 1024.
ulimit -n "$(ulimit -Hn)"
echo "== Open-file limit for the client: $(ulimit -n)"

# VM addresses (private LAN). Everything else comes from the caller's TR_*.
join() { local IFS=,; echo "$*"; }
nodes=(); metrics=()
for ((i = 0; i < ${#CACHE_HOSTS[@]}; i++)); do
  nodes+=("http://${CACHE_HOSTS[$i]}:${CACHE_PORTS[$i]}")
  metrics+=("http://${CACHE_HOSTS[$i]}:${METRICS_PORTS[$i]}")
done
export TR_NODES; TR_NODES=$(join "${nodes[@]}")
export TR_METRICS_NODES; TR_METRICS_NODES=$(join "${metrics[@]}")
export TR_CONTROL_API=http://127.0.0.1:9000
export TR_CASSANDRA_ENDPOINT="$CASSANDRA_HOST:$CASSANDRA_PORT"
echo "   TR_NODES=$TR_NODES"
echo "   TR_CASSANDRA_ENDPOINT=$TR_CASSANDRA_ENDPOINT  cache timeout ${TR_CACHE_TIMEOUT_MS:-10 (default)} ms"

# Write <run>_deployment.json: what code, toolchain and machines produced a run.
record_deployment() {
  local out=$1
  local tr_settings
  tr_settings=$(env | grep '^TR_' | sort | python3 -c '
import json, sys
print(json.dumps(dict(line.rstrip("\n").split("=", 1) for line in sys.stdin), indent=2))')
  local vms="" host
  for host in "${CACHE_HOSTS[@]}"; do
    vms+=$("${SSH[@]}" "$SSH_USER@$host" \
      "printf '\"%s\": {\"kernel\": \"%s\", \"node_sha256\": \"%s\", \"strategy\": \"%s\"}, ' \
        \"\$(hostname)\" \"\$(uname -r)\" \
        \"\$(sha256sum ~/$REMOTE_DIR/bin/twin_ring_node | cut -d' ' -f1)\" \
        \"\$(sed -n 's/^CACHE_STRATEGY=//p' ~/$REMOTE_DIR/cache.env)\"")
  done
  local cassandra
  cassandra=$("${SSH[@]}" "$SSH_USER@$CASSANDRA_HOST" \
    "printf '{\"hostname\": \"%s\", \"kernel\": \"%s\", \"package\": \"%s\", \"settings\": \"%s\"}' \
      \"\$(hostname)\" \"\$(uname -r)\" \
      \"\$(dpkg-query -W -f='\${Version}' cassandra 2>/dev/null || nodetool version 2>/dev/null | sed -n 's/^ReleaseVersion: //p' || echo unknown)\" \
      \"\$(grep -E '^(concurrent_reads|concurrent_writes|concurrent_compactors|read_request_timeout|native_transport_max_threads|rpc_address|listen_address):' /etc/cassandra/cassandra.yaml | tr '\n' ';' | tr -d '\"') cpu_quota: \$(systemctl show cassandra -p CPUQuotaPerSecUSec --value); jvm: \$(ps -o args= -C java | grep -oE -- '-Xm[xsn][0-9]+[mMgG]' | sort -u | tr '\n' ' ')\"")
  cat > "$out" <<EOF
{
  "deployment": "vm",
  "recorded_at": "$(date -Iseconds)",
  "git": {
    "revision": "$(git rev-parse HEAD)",
    "branch": "$(git rev-parse --abbrev-ref HEAD)",
    "uncommitted_changes": $( [[ -n "$(git status --porcelain --untracked-files=no)" ]] && echo true || echo false )
  },
  "toolchain": {"rustc": "$(rustc --version)", "cargo": "$(cargo --version)"},
  "runner": {"hostname": "$(hostname)", "kernel": "$(uname -r)", "open_file_limit": $(ulimit -n),
             "exp_sha256": "$(sha256sum target/release/exp | cut -d' ' -f1)"},
  "cache_vms": {${vms%, }},
  "cassandra": $cassandra,
  "tr_settings": $tr_settings
}
EOF
  python3 -m json.tool "$out" > /dev/null || echo "WARNING: $out is not valid JSON" >&2
}

for strategy in "${STRATEGIES[@]}"; do
  echo
  echo "======================================================================"
  echo "  Strategy: $strategy"
  echo "======================================================================"
  bash scripts/vm/set_strategy.sh "$strategy"

  log=$(mktemp)
  set +e
  ./target/release/exp --strategy "$strategy" 2>&1 | tee "$log"
  status=${PIPESTATUS[0]}
  set -e

  csv=$(grep -o 'experiment_results/runs/[^ ]*\.csv' "$log" | head -1 || true)
  rm -f "$log"
  if [[ -n "$csv" ]]; then
    record_deployment "${csv%.csv}_deployment.json"
    echo "  Results: ${csv%.csv}{.csv,_summary.json,_measurements.jsonl,_deployment.json}"
  else
    echo "  WARNING: no results path found in the experiment output" >&2
  fi
  [[ $status -eq 0 ]] || echo "  exp exited with status $status for $strategy" >&2
done

echo
echo "Done: ${STRATEGIES[*]}. Cache nodes are left running; the control API is still up"
echo "(stop it with: bash scripts/vm/control_api.sh stop)."
echo "Charts: copy a run to your Mac and use charts/chart.mjs (workloadgen1 has no Node.js)."
