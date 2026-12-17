#!/usr/bin/env python3
"""Per-node view of cache (L1) health, window by window, from a measurements journal.

For each window: the client's side (L1 attempts per second, connect errors,
10 ms timeouts, p99 of answered lookups) next to the node's own side (lookups
per second it served, its handler p99, requests in progress). If the node's
handler stays fast while the client sees timeouts, the delay is between the
two (network, connection setup, or the client), not in the cache.

Usage: python3 scripts/vm/l1_windows.py <run>_measurements.jsonl [min_offered_rps]
"""
import json
import sys


def ms(us):
    return "-" if us is None else f"{us / 1000:.1f}"


def main():
    path = sys.argv[1]
    min_offered = float(sys.argv[2]) if len(sys.argv) > 2 else 0.0
    print("seq phase        offered | node: attempts/s conn_err timeouts client_p99ms | served/s node_p99ms active | lag_p99ms")
    for line in open(path):
        record = json.loads(line)
        if record.get("type") != "measurement":
            continue
        m = record["measurement"]
        secs = m["duration_secs"] or 1.0
        offered = m["client"]["total"]["offered"] / secs
        if offered < min_offered:
            continue
        lag = m["client"].get("runner", {}).get("start_delay_p99_us")
        nodes = {n["node"]: n for n in m["nodes"]}
        print(f"{m['sequence']:>3} {m['phase']:<12} {offered:>7.0f} | lag {ms(lag)}")
        for i, window in enumerate(m["client"]["by_primary"]):
            name = sorted(nodes)[i] if i < len(nodes) else None
            node = nodes.get(name, {})
            print(
                f"      node {i + 1}: {window.get('l1_attempts', 0) / secs:>8.0f} "
                f"{window.get('l1_connect_errors', 0):>8} {window.get('l1_timeouts', 0):>8} "
                f"{ms(window.get('l1_answered_p99_us')):>8} | "
                f"{node.get('throughput_rps', 0):>8.0f} {ms(node.get('cache_p99_us')):>6} "
                f"{node.get('active_requests', '-'):>6}"
            )


if __name__ == "__main__":
    main()
