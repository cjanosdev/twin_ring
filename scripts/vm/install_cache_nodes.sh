#!/usr/bin/env bash
# Install (or update) the TwinRing cache node on the three cache VMs.
# Run on workloadgen1 from the repository root, after `cargo build --release`.
#
# For each cache VM this:
#   1. copies target/release/twin_ring_node to ~/twinring/bin/ (atomic replace),
#   2. writes ~/twinring/cache.env (strategy, node index, peers, ports),
#      keeping the current strategy if the file already exists,
#   3. installs /etc/systemd/system/twinring-cache.service (sudo) and reloads systemd.
# It does NOT start, enable, or stop anything.
set -euo pipefail

cd "$(dirname "$0")/../.."
source scripts/vm/cluster.env
SSH=(ssh -o BatchMode=yes -i "$SSH_KEY")
SCP=(scp -q -o BatchMode=yes -i "$SSH_KEY")
BINARY=target/release/twin_ring_node

[[ -x "$BINARY" ]] || { echo "missing $BINARY: run cargo build --release first" >&2; exit 1; }
echo "Binary: $BINARY  sha256 $(sha256sum "$BINARY" | cut -c1-16)…  ($(git rev-parse --short HEAD))"

count=${#CACHE_HOSTS[@]}
for ((i = 0; i < count; i++)); do
  host=${CACHE_HOSTS[$i]}
  target="$SSH_USER@$host"
  echo "== node $((i + 1)) (index $i) on $host"

  # Peers: every other node, in ascending index order (what dual-ring expects).
  peers=()
  for ((j = 0; j < count; j++)); do
    ((j == i)) || peers+=("http://${CACHE_HOSTS[$j]}:${CACHE_PORTS[$j]}")
  done
  peer_urls=$(IFS=,; echo "${peers[*]}")
  members=$(seq -s, 0 $((count - 1)))

  "${SSH[@]}" "$target" "mkdir -p ~/$REMOTE_DIR/bin ~/$REMOTE_DIR/hot-store"

  # Copy beside the old binary, then rename: safe even if the node is running.
  "${SCP[@]}" "$BINARY" "$target:$REMOTE_DIR/bin/twin_ring_node.new"
  "${SSH[@]}" "$target" "mv ~/$REMOTE_DIR/bin/twin_ring_node.new ~/$REMOTE_DIR/bin/twin_ring_node"

  # Keep the strategy a previous run selected; default to LRU (the control).
  strategy=$("${SSH[@]}" "$target" \
    "sed -n 's/^CACHE_STRATEGY=//p' ~/$REMOTE_DIR/cache.env 2>/dev/null" || true)
  strategy=${strategy:-lru}

  "${SSH[@]}" "$target" "cat > ~/$REMOTE_DIR/cache.env" <<EOF
# Written by scripts/vm/install_cache_nodes.sh. set_strategy.sh edits CACHE_STRATEGY.
CACHE_STRATEGY=$strategy
NODE_INDEX=$i
CLUSTER_MEMBERS=$members
CLUSTER_SIZE=$count
PEER_URLS=$peer_urls
NODE_PORT=${CACHE_PORTS[$i]}
METRICS_PORT=${METRICS_PORTS[$i]}
NODE_TTL_SECS=$NODE_TTL_SECS
NODE_MAX_ENTRIES=$NODE_MAX_ENTRIES
EOF

  # Fill in the user and home directory, install the unit, reload systemd.
  remote_home=$("${SSH[@]}" "$target" 'echo $HOME')
  sed -e "s#@USER@#$SSH_USER#g" -e "s#@HOME@#$remote_home#g" scripts/vm/twinring-cache.service |
    "${SSH[@]}" "$target" "sudo tee /etc/systemd/system/$CACHE_SERVICE.service > /dev/null && sudo systemctl daemon-reload"

  echo "   strategy=$strategy port=${CACHE_PORTS[$i]} metrics=${METRICS_PORTS[$i]} peers=$peer_urls"
  echo "   service: $("${SSH[@]}" "$target" "systemctl is-active $CACHE_SERVICE || true")"
done
echo "Installed. Nothing was started."
