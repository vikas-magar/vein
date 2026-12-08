import { createServer } from "node:http";
import { readFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { expect, test } from "@playwright/test";
import { createDataDirectory } from "./fixtures";

test("browser reads one Parquet object over CORS-enabled HTTP range requests", async ({ page }) => {
  const directory = await createDataDirectory("SELECT 41::BIGINT AS id", "smoke");
  const payload = await readFile(join(directory, "smoke", "smoke.parquet"));
  let rangeRequests = 0;
  const server = createServer((request, response) => {
    response.setHeader("Access-Control-Allow-Origin", "*");
    response.setHeader("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS");
    response.setHeader("Access-Control-Allow-Headers", "Range");
    response.setHeader("Access-Control-Expose-Headers", "Accept-Ranges, Content-Length, Content-Range, ETag");
    response.setHeader("Accept-Ranges", "bytes");
    response.setHeader("Content-Type", "application/octet-stream");
    response.setHeader("ETag", '"http-parquet-fixture"');
    if (request.method === "OPTIONS") {
      response.statusCode = 204;
      response.end();
      return;
    }
    if (request.method === "HEAD") {
      response.setHeader("Content-Length", payload.length);
      response.end();
      return;
    }
    const range = request.headers.range?.match(/^bytes=(\d+)-(\d*)$/);
    if (range) {
      rangeRequests += 1;
      const start = Number(range[1]);
      const end = Math.min(range[2] ? Number(range[2]) : payload.length - 1, payload.length - 1);
      if (start > end || start >= payload.length) {
        response.statusCode = 416;
        response.end();
        return;
      }
      const bytes = payload.subarray(start, end + 1);
      response.statusCode = 206;
      response.setHeader("Content-Range", `bytes ${start}-${end}/${payload.length}`);
      response.setHeader("Content-Length", bytes.length);
      response.end(bytes);
      return;
    }
    response.setHeader("Content-Length", payload.length);
    response.end(payload);
  });

  try {
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("HTTP fixture did not bind to a TCP port");
    await page.goto("/");
    await expect(page.getByRole("status")).toContainText("Ready", { timeout: 60_000 });
    await page.locator(".cm-content:visible").fill(
      `FROM 'http://127.0.0.1:${address.port}/smoke/smoke.parquet' WITH (format = 'parquet') |> SELECT id`,
    );
    await page.getByRole("button", { name: "Run", exact: true }).first().click();
    const results = page.getByRole("region", { name: "Query results", exact: true });
    await expect(results).toHaveAttribute("data-state", /completed|failed/, { timeout: 60_000 });
    if (await results.getAttribute("data-state") !== "completed") {
      throw new Error("HTTP Parquet query failed: " + await results.innerText());
    }
    await expect(results.getByRole("gridcell", { name: "41", exact: true })).toBeVisible();
    expect(rangeRequests).toBeGreaterThan(0);
  } finally {
    await new Promise<void>(resolve => server.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("browser explains that GCS connections require the native CLI", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByRole("status")).toContainText("Ready", { timeout: 60_000 });
  await page.locator(".cm-content:visible").fill(
    "CREATE CONNECTION gcs_probe TO 'gs://example-bucket/parquet'",
  );
  await page.getByRole("button", { name: "Run", exact: true }).first().click();
  const results = page.getByRole("region", { name: "Query results", exact: true });
  await expect(results).toHaveAttribute("data-state", "failed", { timeout: 60_000 });
  await expect(results.getByRole("alert")).toContainText(
    "GCS is unavailable in the browser WASM build; use the native CLI",
  );
});
