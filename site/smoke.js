import assert from "node:assert/strict";
import { chromium } from "playwright-core";
import { preview } from "vite";

// Exercise the production bundle under a repository subpath, like GitHub Pages.
const server = await preview({
  base: "/fixture/",
  preview: { host: "127.0.0.1", open: false },
});
let browser;
try {
  browser = await chromium.launch(process.env.CHROME_PATH
    ? { executablePath: process.env.CHROME_PATH }
    : { channel: "chrome" });
  const page = await browser.newPage();
  const url = server.resolvedUrls.local[0];
  const requests = [];
  page.context().on("request", request => requests.push(new URL(request.url()).pathname));
  const expected = [
    "cricket\t2023\t1", "cricket\t2024\t2", "cricket\t2025\t2",
    "nfl\t2023\t1", "nfl\t2024\t2", "nfl\t2025\t2",
  ];
  const button = page.getByRole("button", { name: "Query Parquet with DuckDB" });
  async function ready() {
    await page.waitForFunction(() => !document.querySelector("#query").disabled);
    return page.locator("#status").innerText();
  }
  await page.goto(url);
  assert.equal(await ready(), "Loaded 6 sport-season rows from JSON.");
  assert.deepEqual(await page.locator("#counts tr").allInnerTexts(), expected);
  assert.ok(requests.some(path => path.endsWith("/sports_summary.json")));
  assert.ok(!requests.some(path => /duckdb|parquet|\.wasm$/i.test(path)));
  await button.click();
  assert.equal(await ready(), "Loaded 6 sport-season rows from Parquet.");
  assert.deepEqual(await page.locator("#counts tr").allInnerTexts(), expected);
  assert.ok(requests.some(path => path.endsWith(".wasm")));
  assert.ok(requests.some(path => path.endsWith("/sports_summary.parquet")));

  // A failed optional query must leave the existing table intact.
  await page.route("**/sports_summary.parquet", route => route.fulfill({ status: 404 }));
  await button.click();
  assert.match(await ready(), /Could not query/);
  assert.deepEqual(await page.locator("#counts tr").allInnerTexts(), expected);
  console.log("JSON and on-demand Parquet counts match. No initial DuckDB request.");
} finally {
  await browser?.close();
  await server.close();
}
