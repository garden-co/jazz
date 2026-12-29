import { expect, test, type Page, type WebSocketRoute } from "@playwright/test";

const TIMEOUT = 60_000;

/** Cuts the page's sync with Jazz; Better Auth still answers. */
async function syncSwitch(page: Page) {
  const live = new Set<WebSocketRoute>();
  let cut = false;
  await page.routeWebSocket(/\/jazz\//, (socket) => {
    if (cut) return void socket.close({ code: 1001 });
    socket.connectToServer();
    live.add(socket);
  });
  await page.route(/\/jazz\/.*\/(ws|stream)(\/|\?|$)/, (route) =>
    cut ? route.abort("internetdisconnected") : route.continue(),
  );
  return {
    async cut() {
      cut = true;
      for (const socket of live) await socket.close({ code: 1001 }).catch(() => {});
    },
    restore: () => void (cut = false),
  };
}

async function signIn(page: Page, email: string) {
  await page.getByLabel("Email", { exact: true }).fill(email);
  await page.getByLabel("Password", { exact: true }).fill("correct horse battery");
  await page.getByRole("button", { name: "Sign in", exact: true }).last().click();
}

const task = (page: Page, name: string) =>
  page.getByRole("region", { name: "To do" }).getByText(name);

for (const anyway of [false, true])
  test(`signing out with a change that can't upload: ${anyway ? "sign out anyway" : "wait, then sign out"}`, async ({
    page,
  }) => {
    const sync = await syncSwitch(page);
    const run = Date.now().toString(36);
    const email = `ada-${run}@stage-plan.test`;
    await page.goto("/");
    await page.getByRole("button", { name: "Create an account", exact: true }).click();
    await page.getByLabel("Name", { exact: true }).fill("Ada");
    await page.getByLabel("Email", { exact: true }).fill(email);
    await page.getByLabel("Password", { exact: true }).fill("correct horse battery");
    await page.getByRole("button", { name: "Create account", exact: true }).click();
    await page.getByLabel("Your name", { exact: true }).fill("Ada");
    await page.getByRole("button", { name: "Continue" }).click();
    await page.getByLabel("Show", { exact: true }).fill(`Tour ${run}`);
    await page.getByLabel("Date", { exact: true }).fill("2026-12-04");
    await page.getByRole("button", { name: "Add show" }).click();
    await page.getByLabel("New task", { exact: true }).fill("Book backline");
    await page.getByRole("button", { name: "Add task" }).click();
    await expect(task(page, "Book backline")).toBeVisible({ timeout: TIMEOUT });

    await sync.cut();
    await page.getByLabel("New task", { exact: true }).fill("Order cables");
    await page.getByRole("button", { name: "Add task" }).click();
    await page.getByRole("button", { name: "Sign out", exact: true }).click();
    // Still signed in, and told why.
    await expect(page.getByRole("alert")).toContainText("aren't saved yet", { timeout: TIMEOUT });

    if (anyway) {
      await page.getByRole("button", { name: "Sign out anyway" }).click();
      await expect(page.getByRole("heading", { name: "Sign in to StagePlan" })).toBeVisible();
      sync.restore();
    } else {
      sync.restore();
      await expect(async () => {
        await page.getByRole("button", { name: "Sign out", exact: true }).click();
        await expect(page.getByRole("heading", { name: "Sign in to StagePlan" })).toBeVisible({
          timeout: 8_000,
        });
      }).toPass({ timeout: TIMEOUT });
    }
    // No one is stuck: Ada signs in again.
    await signIn(page, email);
    await expect(task(page, "Book backline")).toBeVisible({ timeout: TIMEOUT });
    if (anyway) await expect(task(page, "Order cables")).toHaveCount(0);
    else await expect(task(page, "Order cables")).toBeVisible({ timeout: TIMEOUT });
  });
