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
  await page.goto(url);
  await page.waitForFunction(() => !document.querySelector("#status")?.textContent.startsWith("Loading"));
  const status = await page.locator("#status").innerText();
  assert.equal(status, "Loaded 6 sport-season rows.");
  const rows = await page.locator("#counts tr").allInnerTexts();
  assert.deepEqual(rows, [
    "cricket\t2023\t1", "cricket\t2024\t2", "cricket\t2025\t2",
    "nfl\t2023\t1", "nfl\t2024\t2", "nfl\t2025\t2",
  ]);
  console.log(status, "All fixture counts match.");
} finally {
  await browser?.close();
  await server.close();
}
