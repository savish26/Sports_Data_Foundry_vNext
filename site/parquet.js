import * as duckdb from "@duckdb/duckdb-wasm";
import wasm from "@duckdb/duckdb-wasm/dist/duckdb-mvp.wasm?url";
import workerUrl from "@duckdb/duckdb-wasm/dist/duckdb-browser-mvp.worker.js?url";

export async function queryCounts(bytes) {
  const worker = new Worker(workerUrl);
  const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), worker);
  try {
    await db.instantiate(wasm);
    await db.registerFileBuffer("sports_summary.parquet", bytes);
    const connection = await db.connect();
    try {
      const rows = await connection.query(
        "SELECT sport, season, games FROM read_parquet('sports_summary.parquet') ORDER BY sport, season",
      );
      return Array.from(rows, row => [row.sport, Number(row.season), Number(row.games)]);
    } finally {
      await connection.close();
    }
  } finally {
    await db.terminate();
  }
}
