import { expect, type Page, test } from "@playwright/test";

// Fails the test on any script error or content security policy violation.
test.beforeEach(async ({ page }) => {
  const problems: string[] = [];
  page.on("pageerror", (e) => problems.push(e.message));
  page.on("console", (m) => {
    if (m.type() === "error" && m.text().includes("Content Security Policy")) problems.push(m.text());
  });
  await page.goto("/");
  await expect(page.getByRole("status").first()).toContainText("Live");
  test.info().annotations.push({ type: "problems", description: "" });
  (page as Page & { problems?: string[] }).problems = problems;
});

test.afterEach(async ({ page }) => {
  expect((page as Page & { problems?: string[] }).problems).toEqual([]);
});

async function addJob(page: Page, type: string, payload: string, extra: { attempts?: string; delay?: string } = {}) {
  await page.getByRole("button", { name: "Add job" }).click();
  const form = page.getByRole("dialog", { name: "Add job" });
  await form.getByLabel("Type").selectOption(type);
  await form.getByLabel("Payload (JSON)").fill(payload);
  if (extra.attempts) await form.getByLabel("Max attempts").fill(extra.attempts);
  if (extra.delay) await form.getByLabel("Delay in seconds").fill(extra.delay);
  await form.getByRole("button", { name: "Add job" }).click();
  return page.getByRole("dialog", { name: /^Job / });
}

test("a job can be created and inspected until it succeeds", async ({ page }) => {
  const detail = await addJob(page, "echo", '{"message": "from the browser"}');
  await expect(detail.getByText("Succeeded")).toBeVisible();
  await expect(detail.getByRole("heading", { name: "Result" })).toBeVisible();
  await expect(detail.locator("pre").first()).toContainText("from the browser");
});

test("a dead-lettered job shows its attempts and can be retried", async ({ page }) => {
  const detail = await addJob(page, "fail", '{"transient": true}', { attempts: "1" });
  await expect(detail.getByText("Dead letter")).toBeVisible();
  await expect(detail.getByText("Attempt 1, transient")).toBeVisible();
  await detail.getByRole("button", { name: "Retry job" }).click();
  await expect(page.getByText("Job requeued.")).toBeVisible();
  await detail.getByRole("button", { name: "Close" }).click();

  await page.getByRole("navigation", { name: "Job lifecycle" }).getByRole("button", { name: /Dead letter/ }).click();
  await expect(page.getByLabel("Status")).toHaveValue("dead_lettered");
  await page.getByRole("button", { name: "Retry all dead-lettered" }).click();
  await expect(page.getByText(/Requeued \d+ dead-lettered jobs\./)).toBeVisible();
});

test("a scheduled job can be cancelled", async ({ page }) => {
  const detail = await addJob(page, "echo", "{}", { delay: "3600" });
  await detail.getByRole("button", { name: "Cancel job" }).click();
  await expect(detail.getByText("Cancelled", { exact: true })).toBeVisible();
});

test("invalid input is explained", async ({ page }) => {
  await page.getByRole("button", { name: "Add job" }).click();
  const form = page.getByRole("dialog", { name: "Add job" });
  await form.getByLabel("Payload (JSON)").fill("{nope");
  await form.getByRole("button", { name: "Add job" }).click();
  await expect(form.getByText("The payload is not valid JSON.")).toBeVisible();
});

test("the demo workload runs and workers report activity", async ({ page }) => {
  const succeeded = page.getByTestId("count-succeeded");
  const before = Number((await succeeded.textContent())!.replaceAll(",", ""));
  await page.getByRole("button", { name: "Run demo workload" }).click();
  await expect(page.getByText("Added 60 synthetic jobs.")).toBeVisible();
  await expect.poll(async () => Number((await succeeded.textContent())!.replaceAll(",", "")), { timeout: 30_000 }).toBeGreaterThan(before + 20);
  await expect(page.getByRole("region", { name: "Workers" }).getByText("active").first()).toBeVisible();
});

test("fits a phone screen", async ({ page }) => {
  await page.setViewportSize({ width: 375, height: 800 });
  await expect(page.getByRole("navigation", { name: "Job lifecycle" })).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(375);
});
