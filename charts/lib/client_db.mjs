// Database metrics measured by the client. Under look-aside (cache_access
// "look_aside_v1") only the client reads Cassandra, and these totals include
// the keys of a stopped node, which has no row in the per-node CSV.
// Returns null for older runs, whose summaries lack these fields.
export function clientDbSeries(summary) {
  const measurements = Array.isArray(summary?.measurements) ? summary.measurements : [];
  const valid = measurements.filter(
    (row) => Number(row.duration_secs) > 0 && row.client?.total?.db_hits != null,
  );
  if (!valid.length) return null;
  const t0 = Math.min(...measurements.map((row) => row.timestamp_ms));
  const x = (row) => Math.round((row.timestamp_ms - t0) / 1000);
  const total = (row, field) => Number(row.client.total[field] ?? 0);
  const perSecond = (field) =>
    valid.map((row) => ({ x: x(row), y: total(row, field) / Number(row.duration_secs) }));
  const latency = (field) =>
    valid
      .filter((row) => row.client.total[field] != null)
      .map((row) => ({ x: x(row), y: total(row, field) }));
  return {
    errors: valid.map((row) => ({ x: x(row), y: total(row, "db_errors") })),
    afterMiss: perSecond("db_after_l1_miss"),
    failover: perSecond("db_after_failover"),
    p50: latency("db_p50_us"),
    p99: latency("db_p99_us"),
  };
}

// Every failed logical read, whatever the cause (older runs had only the
// first two categories).
export function failedReads(total) {
  return ["http_errors", "transport_errors", "db_failed_reads", "not_found_reads", "lease_timeouts"]
    .reduce((sum, field) => sum + Number(total?.[field] ?? 0), 0);
}
