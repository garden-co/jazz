import { readFile } from "node:fs/promises";
import { join } from "node:path";
import type { Route } from "@playwright/test";
import { expect, test } from "./fixtures.js";

const distEmbedded = join(import.meta.dirname, "../../dist-embedded");
const SECRET = "secret-title";
const TYPES: Record<string, string> = {
  html: "text/html",
  js: "text/javascript",
  css: "text/css",
  gz: "application/gzip",
};

/** The fixture page is on another origin than the backend: let it read the answers. */
async function withCors(route: Route) {
  const request = route.request();
  const cors = {
    "access-control-allow-origin": (await request.headerValue("origin")) ?? "*",
    "access-control-allow-credentials": "true",
    "access-control-allow-headers":
      (await request.headerValue("access-control-request-headers")) ?? "",
  };
  if (request.method() === "OPTIONS") return route.fulfill({ status: 204, headers: cors });
  const headers = { ...(await request.allHeaders()), origin: new URL(request.url()).origin };
  const response = await route.fetch({ headers });
  return route.fulfill({ response, headers: { ...response.headers(), ...cors } });
}

test("an app with encrypted columns: the overlay says why it shows no rows, the backend's page still shows the plain tables", async ({
  page,
  context,
}) => {
  const server = process.env.JAZZ_INSPECTOR_TEST_ENCRYPTED_SERVER_URL!;
  const overlayRuntime: string[] = [];
  await page.route("**/__jazz/embedded/**", async (route) => {
    const file = new URL(route.request().url()).pathname.replace("/__jazz/embedded/", "");
    if (/wasm|worker/.test(file) && !file.endsWith(".js")) overlayRuntime.push(file);
    await route.fulfill({
      contentType: TYPES[file.slice(file.lastIndexOf(".") + 1)],
      body: await readFile(join(distEmbedded, file)),
    });
  });
  await page.route(`${server}/**`, withCors);
  await page.goto(
    `/tests/browser/overlay-encrypted-host.html?secret=${SECRET}&serverUrl=${encodeURIComponent(server)}`,
  );
  // The page's own runtime holds the keys.
  await expect(page.locator("#host-status")).toHaveText(`Host reads: ${SECRET}`, {
    timeout: 25_000,
  });

  const overlay = page.frameLocator('iframe[title="jazz-inspector"]');
  for (const table of ["tasks", "notes"]) {
    await overlay.getByRole("link", { name: `View ${table} data` }).click();
    await expect(overlay.getByRole("alert")).toContainText("This app has encrypted columns");
  }
  await expect(overlay.getByText(SECRET)).toHaveCount(0);
  // Only the plain build, gzipped.
  expect(overlayRuntime).toEqual([expect.stringMatching(/^assets\/jazz_wasm_plain_bg-[^/]+\.gz$/)]);

  const inspector = await context.newPage();
  const requested: string[] = [];
  inspector.on("request", (request) => requested.push(request.url()));
  await inspector.goto(`${server}/inspect/`);
  await inspector.getByRole("link", { name: "View notes data" }).click();
  // Each run adds its note to the same backend, so a repeated test finds several.
  await expect(inspector.getByText("Plain note").first()).toBeVisible({ timeout: 10_000 });
  // It reads through the backend's API: no WASM, no worker.
  expect(requested.filter((url) => /wasm|worker/.test(url))).toEqual([]);
});
