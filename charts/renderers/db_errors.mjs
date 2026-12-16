import * as fs from "fs";
import * as path from "path";
import { extractSeries } from "../lib/pivot.mjs";
import { STRATEGY_COLORS } from "../lib/load_csv.mjs";
import { buildAnnotations } from "../lib/annotations.mjs";
import { getCanvas } from "../lib/canvas.mjs";
import { clientDbSeries } from "../lib/client_db.mjs";

export async function renderDbErrors(bySecond, faultStart, faultEnd, runEnd, strategies, summaries, outDir) {
  // Prefer the client's totals (they include a stopped node's keys); fall
  // back to the per-node CSV for runs recorded before look-aside.
  const csv = extractSeries(bySecond, strategies, "db_errors").datasets;
  const datasets = strategies.map(strategy => ({
    strategy,
    data: clientDbSeries(summaries[strategy])?.errors
      ?? csv.find(d => d.strategy === strategy)?.data ?? [],
  }));
  const annotations = buildAnnotations(faultStart, faultEnd, summaries, null, null);

  const config = {
    type: "line",
    data: {
      datasets: datasets.map(d => ({
        label: d.strategy,
        data: d.data,
        borderColor: STRATEGY_COLORS[d.strategy] ?? "#888",
        backgroundColor: "transparent",
        borderWidth: 2,
        pointRadius: 0,
        spanGaps: true,
        fill: false,
      })),
    },
    options: {
      animation: false,
      plugins: {
        title: { display: true, text: "DB errors per window (Cassandra saturation signal)" },
        legend: { position: "top" },
        annotation: { annotations },
      },
      scales: {
        x: { type: "linear", max: runEnd, title: { display: true, text: "Elapsed seconds" } },
        y: { title: { display: true, text: "DB errors" }, beginAtZero: true },
      },
    },
  };

  const buf = await getCanvas(1200, 500).renderToBuffer(config);
  const outPath = path.join(outDir, "db_errors.png");
  fs.writeFileSync(outPath, buf);
  console.log(`  ✓ ${outPath}`);
}
