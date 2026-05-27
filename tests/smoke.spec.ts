import { expect, test } from "@playwright/test";

test.setTimeout(120_000);

test("walks the command center flow and starts live picking", async ({ page }) => {
  await page.goto("/forecast");
  await expect(page.getByText(/Order Picking Execution/i)).toBeVisible();
  await expect(page.getByRole("heading", { name: /Demand forecast/i })).toBeVisible({ timeout: 60_000 });
  await expect(page.getByRole("heading", { name: /Rhine Valley DC/i })).toBeVisible();

  await page.getByRole("link", { name: /Drill in/i }).first().click();
  await expect(page.getByRole("heading", { name: /Staffing recommendation/i })).toBeVisible();
  await expect(page.getByRole("button", { name: /Approve selected shift/i })).toBeVisible();

  await page.getByRole("link", { name: "Live Picking", exact: true }).click();
  await expect(page.getByText(/Live pick queue/i)).toBeVisible();

  await expect(page.getByRole("button", { name: /Rush order/i })).toBeEnabled({ timeout: 15_000 });
  await page.getByRole("button", { name: /Rush order/i }).click();
  await expect(page.getByText(/RUSH|rush/i)).toBeVisible({ timeout: 10_000 });
  await expect(page.getByRole("button", { name: /standard/i }).first()).toBeVisible();
});
