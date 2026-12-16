#!/usr/bin/env bash
# Select a cache strategy on all three cache VMs and restart them empty.
#   bash scripts/vm/set_strategy.sh lru|dual-ring|ttl-tiered|leased|combined
# Run on workloadgen1. Edits CACHE_STRATEGY in ~/twinring/cache.env on each
# cache VM, restarts the twinring-cache service (a fresh, cold cache), and waits
# until every node reports the new strategy on GET /strategy.
set -euo pipefail

cd "$(dirname "$0")/../.."
source scripts/vm/cluster.env
SSH=(ssh -o BatchMode=yes -i "$SSH_KEY")

strategy=${1:?usage: $0 lru|dual-ring|ttl-tiered|leased|combined}
case "$strategy" in
  lru|dual-ring|ttl-tiered|leased|combined) ;;
  *) echo "unknown strategy: $strategy" >&2; exit 2 ;;
esac

for ((i = 0; i < ${#CACHE_HOSTS[@]}; i++)); do
  host=${CACHE_HOSTS[$i]}
  "${SSH[@]}" "$SSH_USER@$host" \
    "sed -i 's/^CACHE_STRATEGY=.*/CACHE_STRATEGY=$strategy/' ~/$REMOTE_DIR/cache.env && sudo systemctl restart $CACHE_SERVICE"
done

# Wait (up to 30 s per node) until each node answers with the new strategy.
for ((i = 0; i < ${#CACHE_HOSTS[@]}; i++)); do
  url="http://${CACHE_HOSTS[$i]}:${CACHE_PORTS[$i]}"
  for attempt in $(seq 1 30); do
    reported=$(curl -s --max-time 2 "$url/strategy" || true)
    [[ "$reported" == *"\"$strategy\""* ]] && break
    if ((attempt == 30)); then
      echo "node $((i + 1)) ($url) did not report $strategy within 30 s (last reply: ${reported:-none})" >&2
      exit 1
    fi
    sleep 1
  done
  echo "node $((i + 1)) $url → $strategy"
done
