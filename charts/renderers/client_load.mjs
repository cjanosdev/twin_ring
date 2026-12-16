import * as fs from "fs";
import * as path from "path";
import { buildAnnotations } from "../lib/annotations.mjs";
import { getCanvas } from "../lib/canvas.mjs";
import { clientLoadSeries } from "../lib/client_load.mjs";

export async function renderClientLoad(faultStart, faultEnd, runEnd, strategies, summaries, outDir) {
  const datasets = [];
  for (const strategy of strategies) {
    const series = clientLoadSeries(summaries[strategy]);
    if (!series) continue;
    for (const [field, color, dash] of [
      ["offered", "#111827", [8, 4]],
      ["admitted", "#2563eb", [4, 3]],
      ["goodput", "#16a34a", []],
      ["failed", "#dc2626", []],
      ["slow", "#f59e0b", [2, 2]],
      ["shed", "#7c3aed", []],
    ]) {
      datasets.push({
        label: `${strategy} ${{ goodput: "goodput", failed: "failed", slow: "slow completed (≥100ms)", offered: "offered", admitted: "admitted", shed: "shed" }[field]}`,
        data: series[field],
        borderColor: color,
        backgroundColor: "transparent",
        borderWidth: field === "goodput" ? 2 : 1.5,
        borderDash: dash,
        pointRadius: 0,
        spanGaps: true,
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
        title: { display: true, text: "Client outcomes: goodput, failures, and slow completed requests" },
        legend: { position: "top" },
        annotation: { annotations: buildAnnotations(faultStart, faultEnd, {}, "", "") },
      },
      scales: {
        x: { type: "linear", max: runEnd, title: { display: true, text: "Elapsed seconds" } },
        y: { title: { display: true, text: "Requests / second" }, beginAtZero: true },
      },
    },
  };

  const buffer = await getCanvas(1200, 500).renderToBuffer(config);
  const outPath = path.join(outDir, "client_load.png");
  fs.writeFileSync(outPath, buffer);
  console.log(`  ✓ ${outPath}`);
}
