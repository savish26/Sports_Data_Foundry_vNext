import * as duckdb from "@duckdb/duckdb-wasm";
import wasm from "@duckdb/duckdb-wasm/dist/duckdb-mvp.wasm?url";
import workerUrl from "@duckdb/duckdb-wasm/dist/duckdb-browser-mvp.worker.js?url";

const status = document.querySelector("#status");
const body = document.querySelector("#counts");

async function showCounts() {
  const worker = new Worker(workerUrl);
  const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), worker);
  try {
    await db.instantiate(wasm);
    const input = new URL("data/sports_summary.parquet", document.baseURI);
    const response = await fetch(input, { credentials: "omit" });
    if (!response.ok || Number(response.headers.get("Content-Length")) > 1_000_000) {
      throw new Error("Fixture file was not available within the size limit.");
    }
    const bytes = await response.arrayBuffer();
    if (bytes.byteLength > 1_000_000) throw new Error("Fixture file is too large.");
    await db.registerFileBuffer("sports_summary.parquet", new Uint8Array(bytes));
    const connection = await db.connect();
    try {
      const rows = await connection.query(
        "SELECT sport, season, games FROM read_parquet('sports_summary.parquet') ORDER BY sport, season",
      );
      for (const row of rows) {
        const tr = document.createElement("tr");
        for (const value of [row.sport, row.season, row.games]) {
          const td = document.createElement("td");
          td.textContent = String(value);
          tr.append(td);
        }
        body.append(tr);
      }
      document.querySelector("table").hidden = false;
      status.textContent = "Loaded " + rows.numRows + " sport-season rows.";
    } finally {
      await connection.close();
    }
  } finally {
    await db.terminate();
  }
}

showCounts().catch(() => {
  status.textContent = "Could not load the fixture data. Export a fixture snapshot and serve this folder over HTTP.";
});
