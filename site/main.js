const status = document.querySelector("#status");
const button = document.querySelector("#query");
const body = document.querySelector("#counts");

async function fixture(filename, limit) {
  const input = new URL("data/" + filename, document.baseURI);
  const response = await fetch(input, { credentials: "omit" });
  if (!response.ok || !response.body || Number(response.headers.get("Content-Length")) > limit) {
    throw new Error("Fixture file was not available within the size limit.");
  }
  // Enforce the decoded byte limit even on compressed or chunked responses.
  const reader = response.body.getReader();
  const chunks = [];
  let size = 0;
  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    size += value.byteLength;
    if (size > limit) {
      await reader.cancel();
      throw new Error("Fixture file is too large.");
    }
    chunks.push(value);
  }
  return new Blob(chunks);
}

function showCounts(rows, source) {
  if (!Array.isArray(rows) || !rows.length) throw new Error("Missing fixture counts.");
  const rendered = document.createDocumentFragment();
  for (const row of rows) {
    if (!Array.isArray(row) || row.length !== 3 || typeof row[0] !== "string" ||
        !Number.isSafeInteger(row[1]) || !Number.isSafeInteger(row[2]) || row[2] < 1) {
      throw new Error("Invalid fixture count.");
    }
    const tr = document.createElement("tr");
    for (const value of row) {
      const td = document.createElement("td");
      td.textContent = String(value);
      tr.append(td);
    }
    rendered.append(tr);
  }
  body.replaceChildren(rendered);
  document.querySelector("table").hidden = false;
  status.textContent = "Loaded " + rows.length + " sport-season rows from " + source + ".";
}

button.addEventListener("click", async () => {
  button.disabled = true;
  status.textContent = "Loading DuckDB and querying Parquet…";
  try {
    const file = await fixture("sports_summary.parquet", 1_000_000);
    const { queryCounts } = await import("./parquet.js");
    showCounts(await queryCounts(new Uint8Array(await file.arrayBuffer())), "Parquet");
  } catch {
    status.textContent = "Could not query the Parquet fixture. Check the export and try again.";
  } finally {
    button.disabled = false;
  }
});

try {
  const summary = await fixture("sports_summary.json", 16_384);
  showCounts(JSON.parse(await summary.text()), "JSON");
} catch {
  status.textContent = "The summary is unavailable. You can still query the Parquet fixture.";
} finally {
  button.disabled = false;
}
