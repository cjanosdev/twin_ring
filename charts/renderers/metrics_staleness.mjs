import * as fs from "fs";
import * as path from "path";
import { buildAnnotations } from "../lib/annotations.mjs";
import { getCanvas } from "../lib/canvas.mjs";

// Cache-node metrics are pull-based. When a node cannot answer /stats, plot the
// age of its last successful snapshot instead of turning the missing value into
// a zero-latency or absent timeline.
export async function renderMetricsStaleness(faultStart, faultEnd, runEnd, strategies, summaries, outDir) {
  const datasets = [];
  const colors = ["#2563eb", "#dc2626", "#16a34a"];
  for (const strategy of strategies) {
    const measurements = summaries[strategy]?.measurements;
    if (!Array.isArray(measurements) || !measurements.length) continue;
    const t0 = measurements[0].timestamp_ms;
    const knownNodes = [...new Set(measurements.flatMap(m => (m.nodes ?? []).map(n => n.node)))].sort();
    const lastSeen = new Map();
    const series = new Map(knownNodes.map(node => [node, []]));
    for (const measurement of measurements) {
      const seen = new Set((measurement.nodes ?? []).map(n => n.node));
      for (const node of knownNodes) {
        if (seen.has(node)) lastSeen.set(node, measurement.timestamp_ms);
        const last = lastSeen.get(node);
        series.get(node).push({
          x: Math.round((measurement.timestamp_ms - t0) / 1000),
          y: last == null ? null : (measurement.timestamp_ms - last) / 1000,
        });
      }
    }
    knownNodes.forEach((node, index) => datasets.push({
      label: `${strategy} ${node.replace("http://localhost:", "node:")}`,
      data: series.get(node).filter(point => point.y != null),
      borderColor: colors[index % colors.length],
      backgroundColor: "transparent",
      borderWidth: 2,
      pointRadius: 0,
      spanGaps: false,
    }));
  }
  if (!datasets.length) return;
  const config = {
    type: "line",
    data: { datasets },
    options: {
      animation: false,
      plugins: {
        title: { display: true, text: "Age of last cache-node metrics snapshot" },
        legend: { position: "top" },
        annotation: { annotations: buildAnnotations(faultStart, faultEnd, {}, "", "") },
      },
      scales: {
        x: { type: "linear", max: runEnd, title: { display: true, text: "Elapsed seconds" } },
        y: { title: { display: true, text: "Seconds since last /stats response" }, beginAtZero: true },
      },
    },
  };
  const outPath = path.join(outDir, "metrics_staleness.png");
  fs.writeFileSync(outPath, await getCanvas(1200, 500).renderToBuffer(config));
  console.log(`  ✓ ${outPath}`);
}
