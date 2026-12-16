import * as fs from "fs";
import * as path from "path";
import { STRATEGY_COLORS } from "../lib/load_csv.mjs";
import { getCanvas } from "../lib/canvas.mjs";

// Despite the historical filename, this is now a recovery trajectory: the
// question is whether regular service returns and remains there, not when the
// first three acceptable windows happened to occur.
export async function renderRecoveryBar(strategies, summaries, outDir) {
  const datasets = [];
  for (const strategy of strategies) {
    const summary = summaries[strategy];
    const measurements = summary?.measurements;
    const baseline = Number(summary?.baseline_successful_rps);
    const start = Number(summary?.recovery_started_ms);
    if (!Array.isArray(measurements) || !measurements.length || !baseline || !start) continue;
    const assessments = new Map((summary.assessments ?? []).map(a => [a.timestamp_ms, a.state]));
    const observation = measurements.filter(m => m.timestamp_ms >= start && m.client?.total && m.duration_secs > 0);
    const points = observation.map(m => ({
      x: (m.timestamp_ms - start) / 1000,
      y: (Number(m.client.total.successful) / Number(m.duration_secs)) / baseline,
    }));
    datasets.push({
      label: `${strategy} goodput / baseline`,
      data: points,
      borderColor: STRATEGY_COLORS[strategy] ?? "#888",
      backgroundColor: "transparent",
      borderWidth: 2,
      pointRadius: 0,
      spanGaps: false,
    });
    const unknown = observation
      .filter(m => assessments.get(m.timestamp_ms) === "unknown")
      .map(m => ({ x: (m.timestamp_ms - start) / 1000, y: 0 }));
    if (unknown.length) datasets.push({
      label: `${strategy} missing evidence`, data: unknown, showLine: false,
      pointRadius: 3, pointStyle: "crossRot", borderColor: "#f59e0b", backgroundColor: "#f59e0b",
    });
  }
  if (!datasets.length) return;
  const horizon = Math.max(...datasets.flatMap(d => d.data.map(p => p.x)));
  for (const [label, y, color, dash] of [
    ["regular baseline", 1.0, "#16a34a", []],
    ["recovery threshold", 0.9, "#dc2626", [6, 4]],
  ]) datasets.push({ label, data: [{x: 0, y}, {x: horizon, y}], borderColor: color, borderDash: dash, borderWidth: 1.5, pointRadius: 0 });
  const config = {
    type: "line",
    data: { datasets },
    options: {
      animation: false,
      plugins: {
        title: { display: true, text: "Recovery trajectory: sustained return to regular goodput" },
        subtitle: { display: true, text: "Green = regular baseline; red = 90% recovery threshold; crosses = missing node evidence" },
        legend: { position: "top" },
      },
      scales: {
        x: { type: "linear", title: { display: true, text: "Seconds after regular load returned" } },
        y: { title: { display: true, text: "Successful reads / regular baseline" }, beginAtZero: true, suggestedMax: 1.1 },
      },
    },
  };
  const outPath = path.join(outDir, "recovery_bar.png");
  fs.writeFileSync(outPath, await getCanvas(1200, 500).renderToBuffer(config));
  console.log(`  ✓ ${outPath}`);
}
