#!/usr/bin/env python3
"""Summarize TwinRing experiment runs into per-run and per-strategy tables.

Reads each run's <run>_summary.json (written by the experiment) and, if present,
<run>_deployment.json. Standard library only, so it runs on workloadgen1 and on
the Mac.

Examples:
    python3 scripts/analyze_runs.py --batch experiment_results/batches/vm-node-outage-...
    python3 scripts/analyze_runs.py experiment_results/runs/2026-12-16 --scenario node-outage
    python3 scripts/analyze_runs.py ... --out results/   # also write CSV files

Per run it reports:
  outcome and time to recovery (from the experiment's own verdict);
  the regular baseline (successful reads/s, hit rate, client p95);
  during the fault (overload / stopping / outage / restart phases):
    database reads/s (mean and peak), DB errors, reads made during failover,
    backup hits, failed requests, and the lowest goodput as a share of baseline;
  during observation: database reads/s and failed requests in the first 30 s,
    and the lowest goodput as a share of baseline;
  whether the load generator kept up (the run's runner_health check).

Runs where the runner fell behind after warmup are INVALID: they are listed
but left out of the per-strategy table. Runs recorded before the check existed
are "unchecked" and also left out unless --include-unchecked is given.
"""

import argparse
import csv
import glob
import json
import os
import statistics
import sys

FAULT_PHASES = {"overload", "stopping_node", "node_outage", "restarting_node"}
FAILURE_FIELDS = ["http_errors", "transport_errors", "db_failed_reads",
                  "not_found_reads", "lease_timeouts"]
STRATEGY_ORDER = ["lru", "ttl-tiered", "dual-ring", "leased", "combined"]


def db_calls(total):
    return sum(total.get(k, 0) or 0 for k in ("db_hits", "db_not_found", "db_errors"))


def failed(total):
    return sum(total.get(k, 0) or 0 for k in FAILURE_FIELDS)


def per_second(rows, value):
    return [value(r["client"]["total"]) / r["duration_secs"]
            for r in rows if r.get("duration_secs", 0) > 0]


def run_metrics(path):
    s = json.load(open(path))
    rows = s.get("measurements") or []
    base_rps = s.get("baseline_successful_rps") or 0
    fault = [r for r in rows if r.get("phase") in FAULT_PHASES]
    observe = [r for r in rows if r.get("phase") == "observe"]
    start = s.get("recovery_started_ms")
    early = [r for r in observe if start is not None
             and 0 <= (r["timestamp_ms"] - start) / 1000 <= 30]

    fault_db = per_second(fault, db_calls)
    early_db = per_second(early, db_calls)
    goodput_fault = per_second(fault, lambda t: t.get("successful", 0))
    goodput_obs = per_second(observe, lambda t: t.get("successful", 0))
    total = lambda rs, f: sum(f(r["client"]["total"]) for r in rs)

    deployment = {}
    dep_path = path.replace("_summary.json", "_deployment.json")
    if os.path.exists(dep_path):
        deployment = json.load(open(dep_path))

    health = s.get("runner_health")
    if health is None:
        runner = "unchecked"
    else:
        runner = "valid" if health.get("valid") else "INVALID"
    lag = (health or {}).get("worst_start_delay_p99_us")
    rss = (health or {}).get("max_rss_bytes")

    return {
        "run": os.path.basename(path).replace("_summary.json", ""),
        "runner": runner,
        "runner_limited_windows": (health or {}).get("limited_windows_after_warmup"),
        "runner_worst_lag_p99_ms": round(lag / 1000, 2) if lag is not None else None,
        "runner_max_rss_mb": round(rss / 2**20) if rss is not None else None,
        "strategy": s.get("strategy"),
        "scenario": s.get("scenario"),
        "run_status": s.get("run_status"),
        "outcome": s.get("outcome"),
        "time_to_recovery_secs": s.get("time_to_recovery_secs"),
        "relapses": len(s.get("relapse_times_ms") or []),
        "baseline_successful_rps": round(base_rps, 1) if base_rps else None,
        "baseline_hit_rate": s.get("baseline_hit_rate"),
        "baseline_client_p95_ms": (s.get("baseline_client_p95_us") or 0) / 1000 or None,
        "fault_db_reads_per_sec_mean": round(statistics.mean(fault_db), 1) if fault_db else None,
        "fault_db_reads_per_sec_peak": round(max(fault_db), 1) if fault_db else None,
        "fault_db_errors": total(fault, lambda t: t.get("db_errors", 0) or 0),
        "fault_db_reads_during_failover": total(fault, lambda t: t.get("db_after_failover", 0) or 0),
        "fault_backup_hits": total(fault, lambda t: t.get("backup_hits", 0) or 0),
        "fault_failed_requests": total(fault, failed),
        "fault_min_goodput_share": round(min(goodput_fault) / base_rps, 3)
        if goodput_fault and base_rps else None,
        "observe_first30s_db_reads_per_sec": round(statistics.mean(early_db), 1) if early_db else None,
        "observe_first30s_failed_requests": total(early, failed),
        "observe_min_goodput_share": round(min(goodput_obs) / base_rps, 3)
        if goodput_obs and base_rps else None,
        "git_revision": (deployment.get("git") or {}).get("revision", "")[:12],
    }


def find_summaries(paths, batch):
    files = []
    if batch:
        manifest = os.path.join(batch, "manifest.csv")
        with open(manifest) as handle:
            for row in csv.DictReader(handle):
                if row.get("results"):
                    files.append(row["results"].replace(".csv", "_summary.json"))
    for p in paths:
        if os.path.isdir(p):
            files += glob.glob(os.path.join(p, "**", "*_summary.json"), recursive=True)
        else:
            files += glob.glob(p)
    return sorted({f for f in files
                   if os.path.exists(f) and "cassandra_capacity" not in f})


def describe(values, digits=1):
    values = [v for v in values if v is not None]
    if not values:
        return "–"
    if len(values) == 1:
        return f"{values[0]:.{digits}f}"
    return f"{statistics.mean(values):.{digits}f} ± {statistics.stdev(values):.{digits}f}"


def strategy_rows(runs):
    groups = {}
    for r in runs:
        groups.setdefault(r["strategy"], []).append(r)
    ordered = sorted(groups, key=lambda s: STRATEGY_ORDER.index(s) if s in STRATEGY_ORDER else 99)
    rows = []
    for strategy in ordered:
        rs = groups[strategy]
        completed = [r for r in rs if r["run_status"] == "completed"]
        outcomes = {}
        for r in rs:
            outcomes[r["outcome"]] = outcomes.get(r["outcome"], 0) + 1
        recovered = [r["time_to_recovery_secs"] for r in completed
                     if r["time_to_recovery_secs"] is not None]
        rows.append({
            "strategy": strategy,
            "runs": len(rs),
            "completed": len(completed),
            "outcomes": ", ".join(f"{k}: {v}" for k, v in sorted(outcomes.items())),
            "recovery_secs (mean ± sd)": describe(recovered),
            "recovery_secs (median)": f"{statistics.median(recovered):.1f}" if recovered else "–",
            "fault DB reads/s (mean)": describe([r["fault_db_reads_per_sec_mean"] for r in completed]),
            "fault DB reads/s (peak)": describe([r["fault_db_reads_per_sec_peak"] for r in completed]),
            "fault DB errors": describe([r["fault_db_errors"] for r in completed]),
            "fault failover DB reads": describe([r["fault_db_reads_during_failover"] for r in completed]),
            "fault backup hits": describe([r["fault_backup_hits"] for r in completed]),
            "fault min goodput share": describe([r["fault_min_goodput_share"] for r in completed], 2),
            "observe 30s DB reads/s": describe([r["observe_first30s_db_reads_per_sec"] for r in completed]),
            "observe min goodput share": describe([r["observe_min_goodput_share"] for r in completed], 2),
        })
    return rows


def markdown(rows):
    if not rows:
        return "(no rows)"
    headers = list(rows[0])
    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    for row in rows:
        lines.append("| " + " | ".join("" if row[h] is None else str(row[h]) for h in headers) + " |")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("paths", nargs="*", help="summary files, globs, or folders to search")
    parser.add_argument("--batch", help="a batch folder from run_batch_vm.sh (uses its manifest)")
    parser.add_argument("--scenario", help="keep only this scenario (e.g. node-outage)")
    parser.add_argument("--out", help="folder for runs.csv and strategies.csv")
    parser.add_argument("--include-unchecked", action="store_true",
                        help="count runs recorded before the runner check existed")
    args = parser.parse_args()

    files = find_summaries(args.paths, args.batch)
    runs = [run_metrics(f) for f in files]
    if args.scenario:
        runs = [r for r in runs if r["scenario"] == args.scenario]
    if not runs:
        sys.exit("no matching runs found")

    scenarios = sorted({r["scenario"] for r in runs})
    if len(scenarios) > 1:
        print(f"WARNING: mixing scenarios {scenarios}; use --scenario to separate them\n")
    revisions = sorted({r["git_revision"] for r in runs if r["git_revision"]})
    if len(revisions) > 1:
        print(f"WARNING: runs come from different code revisions {revisions}\n")

    usable = {"valid", "unchecked"} if args.include_unchecked else {"valid"}
    counted = [r for r in runs if r["runner"] in usable]
    left_out = [r for r in runs if r["runner"] not in usable]
    if left_out:
        print(f"WARNING: {len(left_out)} run(s) left out of the per-strategy table "
              "(runner fell behind, or not checked):")
        for r in left_out:
            print(f"  {r['run']}: runner {r['runner']}")
        print()
    if not counted:
        sys.exit("no runs with a valid runner check to summarize")

    per_strategy = strategy_rows(counted)
    print(f"## Per strategy ({len(counted)} runs, scenario: {', '.join(scenarios)})\n")
    print(markdown(per_strategy))
    print("\nMeans ± sd use completed runs only; 'outcomes' counts every run in the table.\n")
    print("## Per run (all, including left-out runs)\n")
    print(markdown(runs))

    if args.out:
        os.makedirs(args.out, exist_ok=True)
        for name, rows in (("runs.csv", runs), ("strategies.csv", per_strategy)):
            with open(os.path.join(args.out, name), "w", newline="") as handle:
                writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
        print(f"\nWrote {args.out}/runs.csv and {args.out}/strategies.csv")


if __name__ == "__main__":
    main()
