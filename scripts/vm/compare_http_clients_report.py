#!/usr/bin/env python3
"""Report for scripts/vm/compare_http_clients.sh: one row per run and phase.

Usage: python3 scripts/vm/compare_http_clients_report.py experiment_results/diagnostics/http-client-...

Phases: regular (healthy baseline), outage (node 1 stopped), observe first 30 s
after the restart, observe last 60 s. Rates are per second, averaged over the
phase's windows; latencies are the median of the windows' values (worst shown
where noted). "node1" columns are reads whose L1 node is the stopped node.
"""
import csv
import json
import os
import statistics
import sys


def med(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def fmt(value, digits=0):
    if value is None:
        return "–"
    return f"{value:.{digits}f}"


def rate(rows, field, part=lambda r: r["client"]["total"]):
    values = [(part(r).get(field) or 0) / r["duration_secs"] for r in rows if r["duration_secs"] > 0]
    return statistics.mean(values) if values else None


def failed(total):
    return sum(total.get(k) or 0 for k in
               ("http_errors", "transport_errors", "db_failed_reads", "not_found_reads", "lease_timeouts"))


def phases(summary):
    rows = summary.get("measurements") or []
    restart = (summary.get("outage_events") or {}).get("restart_acknowledged_ms")
    observe = [r for r in rows if r["phase"] == "observe"]
    end = observe[-1]["timestamp_ms"] if observe else None
    return {
        "regular": [r for r in rows if r["phase"] == "regular_work"],
        "outage": [r for r in rows if r["phase"] == "node_outage"],
        "obs first 30s": [r for r in observe if restart and r["timestamp_ms"] - restart <= 30_000],
        "obs last 60s": [r for r in observe if end and end - r["timestamp_ms"] < 60_000],
    }


def peak_connections(path):
    peaks = {}
    if os.path.exists(path):
        for line in open(path):
            for item in line.split()[1:]:
                key, _, count = item.partition("=")
                peaks[key] = max(peaks.get(key, 0), int(count))
    return peaks


def main(folder):
    runs = list(csv.reader(open(os.path.join(folder, "manifest.csv"))))
    header = ["run", "phase", "lag p99 ms (med/worst)", "tick late ms (worst)", "offered/s", "admitted/s",
              "ok/s", "failed/s", "shed/s", "node1 L1 tries/s", "node1 connect err/s",
              "node1 timeouts/s", "node1 conn-err ms p50/p99", "DB reads/s", "DB errors/s",
              "DB p99 ms", "driver timeouts/s", "cassandra cpu%"]
    print("| " + " | ".join(header) + " |")
    print("|" + "---|" * len(header))
    for tag, mode, results in runs:
        if not results:
            print(f"| {tag} | (no results) |")
            continue
        summary = json.load(open(results + "_summary.json"))
        node1 = lambda r: r["client"]["by_primary"][0]
        for name, rows in phases(summary).items():
            if not rows:
                continue
            runner = [r["client"]["runner"] for r in rows]
            lag = [x.get("start_delay_p99_us") for x in runner]
            db_calls = lambda t: (t.get("db_hits") or 0) + (t.get("db_not_found") or 0) + (t.get("db_errors") or 0)
            db_rates = [db_calls(r["client"]["total"]) / r["duration_secs"] for r in rows]
            cells = [
                tag, name,
                f"{fmt(med(lag) and med(lag) / 1000, 2)} / {fmt(max(v for v in lag if v is not None) / 1000 if any(v is not None for v in lag) else None, 1)}",
                fmt(max(x.get("tick_late_max_us") or 0 for x in runner) / 1000, 1),
                fmt(rate(rows, "offered")), fmt(rate(rows, "admitted")), fmt(rate(rows, "successful")),
                fmt(statistics.mean(failed(r["client"]["total"]) / r["duration_secs"] for r in rows)),
                fmt(rate(rows, "shed")),
                fmt(rate(rows, "l1_attempts", node1)), fmt(rate(rows, "l1_connect_errors", node1)),
                fmt(rate(rows, "l1_timeouts", node1)),
                f"{fmt(med(node1(r).get('l1_connect_error_p50_us') for r in rows) and med(node1(r).get('l1_connect_error_p50_us') for r in rows) / 1000, 1)}"
                f" / {fmt(med(node1(r).get('l1_connect_error_p99_us') for r in rows) and med(node1(r).get('l1_connect_error_p99_us') for r in rows) / 1000, 1)}",
                fmt(statistics.mean(db_rates)), fmt(rate(rows, "db_errors")),
                fmt(med(r["client"]["total"].get("db_p99_us") for r in rows) and
                    med(r["client"]["total"].get("db_p99_us") for r in rows) / 1000, 1),
                fmt(statistics.mean(x.get("db_client_timeouts") or 0 for x in runner) / statistics.mean(r["duration_secs"] for r in rows)),
                fmt(med((r.get("cassandra_pressure") or {}).get("cpu_pct") for r in rows)),
            ]
            print("| " + " | ".join(cells) + " |")
    print()
    for tag, mode, results in runs:
        if not results:
            continue
        summary = json.load(open(results + "_summary.json"))
        health = summary.get("runner_health") or {}
        print(f"{tag}: outcome={summary.get('outcome')} runner_valid={health.get('valid')} "
              f"limited_by_phase={health.get('limited_windows_by_phase')} max_rss_MB="
              f"{(health.get('max_rss_bytes') or 0) >> 20}")
        peaks = peak_connections(os.path.join(folder, f"{tag}.conns"))
        print("   peak connections by node/state: " + ", ".join(f"{k}={v}" for k, v in sorted(peaks.items())))


if __name__ == "__main__":
    main(sys.argv[1])
