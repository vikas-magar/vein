import { expect, test } from "@playwright/test";

test("S3 examples run through the picker and connection diagnostics stay accurate", async ({ page }) => {
  test.skip(!process.env.VEIN_S3_TEST_LOCATION, "Set VEIN_S3_TEST_LOCATION to run the public S3 browser check");
  await page.goto("/");
  await expect(page.getByRole("status")).toContainText("Ready", { timeout: 60_000 });
  const summary = page.getByRole("group", { name: "Result summary" });
  await expect(summary).not.toContainText("Connections:");

  await page.getByRole("tab", { name: "Examples", exact: true }).click();
  await page.getByRole("button", { name: /^S3\b/ }).click();
  const editor = page.locator(".cm-content:visible");
  await expect(editor).toContainText("CREATE OR REPLACE CONNECTION warehouse");
  const library = await page.request.get(new URL("/queries/tpch-pipe.json", page.url()).toString());
  const lifecycle = (await library.json()).find((query: { id: string }) => query.id === "S3").query;
  const problems = page.getByRole("button", { name: /Problems \d+/ });
  await editor.press("Control+Home");
  await expect(problems).toContainText("0");
  await editor.fill("CREATE CONNECTION diagnostic_probe TO");
  await expect(problems).toContainText("1", { timeout: 10_000 });
  await editor.fill("CREATE CONNECTION diagnostic_probe TO 's3://example.invalid/root'");
  await expect(problems).toContainText("0", { timeout: 10_000 });
  await expect(summary).not.toContainText("diagnostic_probe");
  await editor.fill(lifecycle);
  await editor.press("Control+Home");
  await expect(problems).toContainText("0", { timeout: 10_000 });

  await page.getByRole("tab", { name: /S3.vein/ }).click();
  const runStatement = (index: number) => page.getByRole("button", { name: "Run", exact: true }).nth(index);
  const results = page.getByRole("region", { name: "Query results", exact: true });
  const run = async (index: number) => {
    await runStatement(index).click();
    await expect(results).toHaveAttribute("data-state", "completed", { timeout: 60_000 });
  };
  await run(0);
  await expect(summary).toContainText("Connections: warehouse");
  await run(1);
  await expect(page.getByRole("gridcell", { name: "warehouse", exact: true })).toBeVisible();

  for (const index of [2, 3, 4, 5, 6]) await run(index);
  const listResponse = page.context().waitForEvent("response", response => {
    const url = new URL(response.url());
    return url.searchParams.get("list-type") === "2" && url.searchParams.get("prefix") === "tpch/nation/";
  });
  await run(7);
  expect((await listResponse).status()).toBe(200);
  await run(8);
  await run(9);
  await expect(page.getByRole("gridcell", { name: "ALGERIA", exact: true })).toBeVisible();
  for (const index of [10, 11, 12, 13, 14]) await run(index);
  await expect(summary).not.toContainText("Connections:");

  await page.getByRole("tab", { name: "Examples", exact: true }).click();
  await page.getByRole("button", { name: /^S3URL\b/ }).click();
  await run(0);
  await expect(page.getByRole("gridcell", { name: "ALGERIA", exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: /^LOCAL\b/ })).toHaveCount(0);
});

test("every self-contained S3 picker example runs and cleans up its connections", async ({ page }) => {
  test.skip(!process.env.VEIN_S3_TEST_LOCATION, "Set VEIN_S3_TEST_LOCATION to run the public S3 browser check");
  await page.goto("/");
  await expect(page.getByRole("status")).toContainText("Ready", { timeout: 60_000 });
  await page.getByRole("tab", { name: "Examples", exact: true }).click();
  await expect(page.getByText("TPC-H and SQL storage examples", { exact: true })).toBeVisible();

  const response = await page.request.get(new URL("/queries/tpch-pipe.json", page.url()).toString());
  const examples: { id: string; title: string; query: string }[] = await response.json();
  const ids = ["S3SECRETS", "S3CREATE", "S3SHOW", "S3FILES", "S3DESC", "S3PREFIX", "S3OPTIONS",
    "S3OBJECT", "S3REPLACE", "S3DROP", "S3MULTI", "S3URL"];
  const storageExamples = examples.filter(example => ids.includes(example.id));
  expect(storageExamples.map(example => example.id)).toEqual(ids);
  expect(examples.some(example => example.id === "LOCAL" || example.query.includes("file://"))).toBe(false);

  const results = page.getByRole("region", { name: "Query results", exact: true });
  const summary = page.getByRole("group", { name: "Result summary" });
  const nationQueryIndex: Record<string, number> = {
    S3SECRETS: 1, S3PREFIX: 1, S3OPTIONS: 1, S3OBJECT: 1, S3REPLACE: 3, S3MULTI: 4, S3URL: 0,
  };
  for (const example of storageExamples) {
    if (example.id === "S3SECRETS") {
      await page.getByRole("button", { name: "Secrets", exact: true }).click();
      const secrets = page.getByRole("dialog", { name: "Session secrets" });
      for (const [name, value] of [["key", "test-access-key"], ["secret", "test-secret-key"]]) {
        await secrets.getByRole("textbox", { name: "Name" }).fill(name);
        await secrets.getByRole("textbox", { name: "Value" }).fill(value);
        await secrets.getByRole("button", { name: "Add or update" }).click();
        await expect(secrets.getByText(name, { exact: true })).toBeVisible();
      }
      await secrets.getByRole("button", { name: "Done" }).click();
    }
    const card = page.getByRole("button", { name: new RegExp(`^${example.id}\\b`) });
    await expect(card).toBeVisible();
    await card.click();
    const runButtons = page.getByRole("button", { name: "Run", exact: true });
    const count = await runButtons.count();
    expect(count, example.id).toBeGreaterThan(0);
    for (let index = 0; index < count; index++) {
      await runButtons.nth(index).click();
      await expect(results, example.id).toHaveAttribute("data-state", "completed", { timeout: 60_000 });
      await expect(results.getByRole("alert"), example.id).toHaveCount(0);
      if (nationQueryIndex[example.id] === index) {
        await expect(results.getByRole("gridcell", { name: "ALGERIA", exact: true }), example.id).toBeVisible();
      }
      if (example.id === "S3SECRETS") {
        await expect(page.locator("body")).not.toContainText("test-access-key");
        await expect(page.locator("body")).not.toContainText("test-secret-key");
      }
      if (example.id === "S3FILES" && index === 1) {
        await expect(results.getByRole("gridcell", { name: /nation\.1\.parquet/ })).toBeVisible();
      }
      if (example.id === "S3DESC" && index === 1) {
        await expect(results.getByRole("gridcell", { name: "n_nationkey", exact: true })).toBeVisible();
      }
      if (example.id === "S3SHOW" && index === 1) {
        await expect(results.getByRole("gridcell", { name: "warehouse", exact: true })).toBeVisible();
      }
    }
    await expect(summary, example.id).not.toContainText("Connections: warehouse");
  }
});

test("session secrets stay out of workbench state and clear when the source reloads", async ({ page }) => {
    await page.goto("/");
    await expect(page.getByRole("status")).toContainText("Ready", { timeout: 60_000 });

    const keyValue = "browser-secret-key-test-value";
    const secretValue = "browser-secret-secret-test-value";
    await page.getByRole("button", { name: "Secrets", exact: true }).click();
    const dialog = page.getByRole("dialog", { name: "Session secrets" });
    await dialog.getByRole("textbox", { name: "Name" }).fill("key");
    await dialog.getByRole("textbox", { name: "Value" }).fill(keyValue);
    await dialog.getByRole("button", { name: "Add or update" }).click();
    await expect(dialog.getByText("key", { exact: true })).toBeVisible();
    await dialog.getByRole("textbox", { name: "Name" }).fill("secret");
    await dialog.getByRole("textbox", { name: "Value" }).fill(secretValue);
    await dialog.getByRole("button", { name: "Show", exact: true }).click();
    await expect(dialog.getByRole("textbox", { name: "Value" })).toHaveAttribute("type", "text");
    await expect(dialog.getByRole("textbox", { name: "Value" })).toHaveValue(secretValue);
    await dialog.getByRole("button", { name: "Hide", exact: true }).click();
    await dialog.getByRole("button", { name: "Add or update" }).click();
    await expect(dialog.getByText("secret", { exact: true })).toBeVisible();
    await expect(dialog.locator("input[type=password]")).toHaveValue("");
    await dialog.getByRole("button", { name: "Done" }).click();

    const editor = page.locator(".cm-content:visible");
    const location = process.env.VEIN_S3_TEST_LOCATION!.replace(/\/$/, "");
    await editor.fill(`CREATE CONNECTION secret_probe TO '${location}' WITH (region='ap-south-2', anonymous=true, access_key_id=SECRET('key'), secret_access_key=SECRET('secret'))`);
    await page.getByRole("button", { name: "Run", exact: true }).first().click();
    const results = page.getByRole("region", { name: "Query results", exact: true });
    await expect(results).toHaveAttribute("data-state", "completed", { timeout: 60_000 });
    await expect(results.getByRole("alert")).toHaveCount(0);
    await editor.fill("FROM @secret_probe('nation/')");
    await page.getByRole("button", { name: "Run", exact: true }).first().click();
    await expect(results).toHaveAttribute("data-state", "completed", { timeout: 60_000 });
    await expect(results.getByRole("gridcell", { name: "ALGERIA", exact: true })).toBeVisible();
    await expect(page.locator("body")).not.toContainText(keyValue);
    await expect(page.locator("body")).not.toContainText(secretValue);
    const savedWorkspace = await page.evaluate(() => localStorage.getItem("vein.workspace.v1") ?? "");
    expect(savedWorkspace).not.toContain(keyValue);
    expect(savedWorkspace).not.toContain(secretValue);

    await page.getByRole("button", { name: "Secrets", exact: true }).click();
    const reopened = page.getByRole("dialog", { name: "Session secrets" });
    await expect(reopened.getByText("key", { exact: true })).toBeVisible();
    await reopened.getByRole("button", { name: "Remove secret secret" }).click();
    await expect(reopened.getByText("secret", { exact: true })).toHaveCount(0);
    await reopened.getByRole("button", { name: "Done" }).click();
    await page.getByRole("button", { name: "Commands", exact: true }).click();
    await page.getByRole("button", { name: "Load public S3 sample" }).click();
    await expect(page.getByRole("status")).toHaveAttribute("data-phase", "ready", { timeout: 60_000 });
    await page.getByRole("button", { name: "Secrets", exact: true }).click();
    await expect(page.getByRole("dialog", { name: "Session secrets" })
      .getByText("No secrets in this session.")).toBeVisible();
    await expect(page.locator("body")).not.toContainText(keyValue);
    await expect(page.locator("body")).not.toContainText(secretValue);
});
