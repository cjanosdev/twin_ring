import * as fs from "fs";
import * as path from "path";
import { buildAnnotations } from "../lib/annotations.mjs";
import { getCanvas } from "../lib/canvas.mjs";
import { STRATEGY_COLORS } from "../lib/load_csv.mjs";

// Client timings live in the measurement journal. One logical read belongs to
// its primary even if it falls back, so this cannot be reconstructed from a
// per-node cache CSV.
export async function renderClientLatency(faultStart, faultEnd, runEnd, strategies, summaries, outDir) {
  const datasets = [];
  for (const strategy of strategies) {
    const measurements = summaries[strategy]?.measurements;
    if (!Array.isArray(measurements) || !measurements.length) continue;
    const t0 = Math.min(...measurements.map(m => m.timestamp_ms));
    const color = STRATEGY_COLORS[strategy] ?? "#888";
    for (const [field, label, dash] of [
      ["completed_latency_p95_us", "all completed reads", []],
      ["success_latency_p95_us", "successful reads", [6, 4]],
    ]) {
      datasets.push({
        label: `${strategy} ${label}`,
        data: measurements.map(m => {
          const v = m.client?.total?.[field];
          return v == null ? null : { x: Math.round((m.timestamp_ms - t0) / 1000), y: v / 1000 };
        }).filter(Boolean),
        borderColor: color,
        backgroundColor: "transparent",
        borderWidth: field === "completed_latency_p95_us" ? 2 : 1.5,
        borderDash: dash,
        pointRadius: 0,
        spanGaps: false,
      });
    }
  }
  if (!datasets.length) return;
  const config = {
    type: "line",
    data: { datasets },
    options: {
      animation: false,
      plugins: {
        title: { display: true, text: "Client end-to-end latency p95 (includes failed reads)" },
        legend: { position: "top" },
        annotation: { annotations: buildAnnotations(faultStart, faultEnd, {}, "", "") },
      },
      scales: {
        x: { type: "linear", max: runEnd, title: { display: true, text: "Elapsed seconds" } },
        y: { title: { display: true, text: "p95 latency (ms)" }, beginAtZero: true },
      },
    },
  };
  const outPath = path.join(outDir, "client_latency.png");
  fs.writeFileSync(outPath, await getCanvas(1200, 500).renderToBuffer(config));
  console.log(`  ✓ ${outPath}`);
}
