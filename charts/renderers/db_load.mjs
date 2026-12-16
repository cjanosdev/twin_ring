import * as fs from "fs";
import * as path from "path";
import { STRATEGY_COLORS } from "../lib/load_csv.mjs";
import { buildAnnotations } from "../lib/annotations.mjs";
import { getCanvas } from "../lib/canvas.mjs";
import { clientDbSeries } from "../lib/client_db.mjs";

// Database load, split by why the client read the database:
// after an L1 cache miss (then written back), or while a key's L1 node was
// unreachable and no backup replica had it (not cached). The research goal is
// to reduce the second kind during a failure.
export async function renderDbLoad(faultStart, faultEnd, runEnd, strategies, summaries, outDir) {
  const datasets = [];
  for (const strategy of strategies) {
    const series = clientDbSeries(summaries[strategy]);
    if (!series) continue;
    const color = STRATEGY_COLORS[strategy] ?? "#888";
    for (const [field, label, dash] of [
      ["afterMiss", "after cache miss", []],
      ["failover", "during failover (not cached)", [6, 4]],
    ]) {
      datasets.push({
        label: `${strategy} ${label}`,
        data: series[field],
        borderColor: color,
        backgroundColor: "transparent",
        borderWidth: field === "afterMiss" ? 2 : 1.5,
        borderDash: dash,
        pointRadius: 0,
        spanGaps: true,
      });
    }
  }
  if (!datasets.length) {
    console.log("  ⚠ db_load.png skipped — no client database metrics (run predates look-aside)");
    return;
  }
  const config = {
    type: "line",
    data: { datasets },
    options: {
      animation: false,
      plugins: {
        title: { display: true, text: "Database reads per second, by cause (client look-aside)" },
        legend: { position: "top" },
        annotation: { annotations: buildAnnotations(faultStart, faultEnd, {}, "", "") },
      },
      scales: {
        x: { type: "linear", max: runEnd, title: { display: true, text: "Elapsed seconds" } },
        y: { title: { display: true, text: "Database reads / second" }, beginAtZero: true },
      },
    },
  };
  const outPath = path.join(outDir, "db_load.png");
  fs.writeFileSync(outPath, await getCanvas(1200, 500).renderToBuffer(config));
  console.log(`  ✓ ${outPath}`);
}
