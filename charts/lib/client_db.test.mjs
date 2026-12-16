import assert from "node:assert/strict";
import test from "node:test";
import { clientDbSeries, failedReads } from "./client_db.mjs";

const round = (timestamp_ms, total) => ({ timestamp_ms, duration_secs: 5, client: { total } });

test("database reads are split by cause and reported per second", () => {
  const series = clientDbSeries({ measurements: [
    round(10_000, { db_hits: 50, db_errors: 0, db_after_l1_miss: 50, db_after_failover: 0, db_p50_us: 800 }),
    round(15_000, { db_hits: 90, db_errors: 10, db_after_l1_miss: 40, db_after_failover: 60, db_p50_us: 4000 }),
  ] });
  assert.deepEqual(series.afterMiss, [{ x: 0, y: 10 }, { x: 5, y: 8 }]);
  assert.deepEqual(series.failover, [{ x: 0, y: 0 }, { x: 5, y: 12 }]);
  assert.deepEqual(series.errors, [{ x: 0, y: 0 }, { x: 5, y: 10 }]);
  assert.deepEqual(series.p50, [{ x: 0, y: 800 }, { x: 5, y: 4000 }]);
});

test("a window without database reads has no latency point rather than zero", () => {
  const series = clientDbSeries({ measurements: [
    round(10_000, { db_hits: 0, db_errors: 0, db_p50_us: null }),
  ] });
  assert.deepEqual(series.p50, []);
});

test("runs recorded before look-aside fall back to the CSV", () => {
  assert.equal(clientDbSeries(null), null);
  assert.equal(clientDbSeries({ measurements: [round(1, { successful: 1 })] }), null);
});

test("every failure category counts as a failed read", () => {
  assert.equal(failedReads({
    http_errors: 1, transport_errors: 2, db_failed_reads: 3, not_found_reads: 4, lease_timeouts: 5,
  }), 15);
  assert.equal(failedReads({ http_errors: 1, transport_errors: 2 }), 3);
  assert.equal(failedReads(undefined), 0);
});
