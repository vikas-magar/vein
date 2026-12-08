import { expect, test } from "@playwright/test";
import { mkdir, rename, rm } from "node:fs/promises";
import { createDataDirectory, replaceQuery } from "./fixtures";

const roots: string[] = [];
test.beforeAll(async () => {
  for (let index = 0; index < 2; index++) {
    const root = await createDataDirectory(); roots.push(root);
    await mkdir(`${root}/warehouse`);
    await rename(`${root}/smoke`, `${root}/warehouse/smoke`);
  }
});
test.afterAll(async () => { for (const root of roots) await rm(root, { recursive: true, force: true }); });

test("results omit the source banner while Details retains source provenance", async ({ page }) => {
  await page.goto("/");
  const input = page.locator('input[type="file"]');
  await input.setInputFiles(`${roots[0]}/warehouse`);
  await expect(page.getByRole("status")).toContainText("Ready", { timeout: 30_000 });
  await replaceQuery(page, "FROM smoke |> AGGREGATE count(*) AS n");
  await page.getByRole("button", { name: "Run", exact: true }).click();
  await expect(page.getByRole("region", { name: "Query results", exact: true })).toHaveAttribute("data-state", "completed");
  await expect(page.getByRole("gridcell", { name: "10000", exact: true })).toBeVisible();
  const source = page.getByRole("note", { name: "Result data source", exact: true });
  await expect(source).toHaveCount(0);
  await input.setInputFiles(`${roots[1]}/warehouse`);
  await expect(page.getByRole("status")).toHaveAttribute("data-phase", "ready");
  await expect(source).toHaveCount(0);
  await expect(page.getByRole("gridcell", { name: "10000", exact: true })).toBeVisible();
  await page.getByRole("tab", { name: "Details", exact: true }).click();
  await expect(page.getByRole("region", { name: "Execution details", exact: true })).toContainText("Previous data selection");
  await page.getByRole("tab", { name: "Results", exact: true }).click();
  await page.getByRole("button", { name: "Run", exact: true }).click();
  await expect(page.getByRole("region", { name: "Query results", exact: true })).toHaveAttribute("data-state", "completed");
  await expect(page.getByRole("gridcell", { name: "10000", exact: true })).toBeVisible();
  await expect(source).toHaveCount(0);
  await page.getByRole("tab", { name: "Details", exact: true }).click();
  await expect(page.getByRole("region", { name: "Execution details", exact: true })).toContainText("Current data selection");
});

test("browser runs the S3 picker lifecycle through SQL-managed connections", async ({page}) => {
  const location = process.env.VEIN_S3_TEST_LOCATION;
  test.skip(!location, "Set VEIN_S3_TEST_LOCATION to run the public S3 browser check");
  await page.goto("/");
  await expect(page.getByRole("status")).toContainText("Ready", {timeout: 60_000});
  const summary = page.getByRole("group", {name: "Result summary"});
  await expect(summary).not.toContainText("Connections: tpch");
  await page.locator('input[type="file"]').setInputFiles(`${roots[0]}/warehouse`);
  await expect(page.getByRole("status")).toContainText("Ready", {timeout: 60_000});
  await expect(summary).not.toContainText("Connections: tpch");
  const sampleResponse = await page.request.get(new URL("/samples/tpch-manifest.json", page.url()).toString());
  expect(sampleResponse.ok()).toBeTruthy();
  const {region} = await sampleResponse.json();
  const query = `CREATE CONNECTION warehouse TO '${location}' WITH (region = '${region}', anonymous = true);\n`
    + "SHOW CONNECTIONS;\n"
    + "FROM @warehouse('nation/') |> WHERE n_regionkey = 0 |> SELECT n_name;\n"
    + "FROM FILES(@warehouse('nation/')) |> SELECT path;\n"
    + "DESCRIBE @warehouse('nation/')";
  await replaceQuery(page, query);
  const runStatement = (index: number) => page.getByRole("button", {name: "Run", exact: true}).nth(index);
  await runStatement(0).click();
  await expect(page.getByRole("region", {name: "Query results", exact: true}))
    .toHaveAttribute("data-state", "completed", {timeout: 60_000});
  await expect(summary).toContainText("Connections: warehouse");
  await runStatement(1).click();
  await expect(page.getByRole("region", {name: "Query results", exact: true}))
    .toHaveAttribute("data-state", "completed", {timeout: 60_000});
  await expect(page.getByRole("gridcell", {name: "warehouse", exact: true})).toBeVisible();
  const listResponse = page.context().waitForEvent("response", response => {
    const url = new URL(response.url());
    return url.searchParams.get("list-type") === "2"
      && url.searchParams.get("prefix") === "tpch/nation/";
  });
  await runStatement(2).click();
  const namedResult = page.getByRole("region", {name: "Query results", exact: true});
  await expect(namedResult).toHaveAttribute("data-state", /completed|failed/, {timeout: 60_000});
  if (await namedResult.getAttribute("data-state") === "failed") {
    throw new Error(`Named S3 query failed: ${await namedResult.innerText()}`);
  }
  await expect(page.getByRole("gridcell", {name: "ALGERIA", exact: true})).toBeVisible();
  expect((await listResponse).status()).toBe(200);
  await runStatement(3).click();
  const filesResult = page.getByRole("region", {name: "Query results", exact: true});
  await expect(filesResult)
    .toHaveAttribute("data-state", "completed", {timeout: 60_000});
  const filesCells = await filesResult.getByRole("gridcell").allTextContents();
  expect(filesCells, `FILES rows: ${JSON.stringify(filesCells)}`).toEqual(expect.arrayContaining([expect.stringContaining("nation")]));
  await runStatement(4).click();
  await expect(page.getByRole("region", {name: "Query results", exact: true}))
    .toHaveAttribute("data-state", "completed", {timeout: 60_000});
  await expect(page.getByRole("gridcell", {name: "n_nationkey", exact: true})).toBeVisible();
  await replaceQuery(page, "FROM smoke |> AGGREGATE count(*) AS n");
  await page.getByRole("button", {name: "Run", exact: true}).click();
  await expect(page.getByRole("region", {name: "Query results", exact: true}))
    .toHaveAttribute("data-state", "completed", {timeout: 60_000});
  await expect(page.getByRole("gridcell", {name: "10000", exact: true})).toBeVisible();
});

test("Safari engine runs TPC-H Q1 from the hosted S3 sample", async ({page}) => {
  test.skip(!process.env.VEIN_S3_TEST_LOCATION, "Set VEIN_S3_TEST_LOCATION to run the public S3 browser check");
  await page.goto("/");
  await expect(page.getByRole("status")).toContainText("Ready", {timeout: 60_000});
  const response = await page.request.get(new URL("/queries/tpch-pipe.json", page.url()).toString());
  const pricingSummary = (await response.json()).find((query: {id: string}) => query.id === "Q1");
  expect(pricingSummary).toBeTruthy();
  await replaceQuery(page, pricingSummary.query);
  await page.getByRole("button", {name: "Run", exact: true}).click();
  await expect(page.getByRole("region", {name: "Query results", exact: true}))
    .toHaveAttribute("data-state", "completed", {timeout: 60_000});
});
