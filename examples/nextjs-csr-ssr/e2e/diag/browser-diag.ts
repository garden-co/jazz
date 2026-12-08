// DIAGNOSTIC ONLY (not for merge): log the page's Wasm requests and failures.
import type { Page } from "@playwright/test";
export async function logWasm(page: Page) {
  if (process.env.DIAG_THROTTLE) { const cdp = await page.context().newCDPSession(page); await cdp.send("Network.emulateNetworkConditions", { offline: false, latency: 0, downloadThroughput: Number(process.env.DIAG_THROTTLE), uploadThroughput: 50_000_000 }); }
  const t = () => new Date().toISOString();
  page.context().on("request", (r) => { if (r.url().endsWith(".wasm")) console.log(`[browser-diag ${t()}] request ${r.url()}`); });
  page.context().on("requestfinished", async (r) => { if (r.url().endsWith(".wasm")) console.log(`[browser-diag ${t()}] finished ${r.url()} ${JSON.stringify((await r.sizes().catch(() => null)))}`); });
  page.context().on("requestfailed", (r) => console.log(`[browser-diag ${t()}] FAILED ${r.url()} ${r.failure()?.errorText}`));
  page.on("console", (m) => { console.log(`[browser-diag ${t()}] console.${m.type()} ${m.text().slice(0, 400)}`); });
  page.on("framenavigated", (f) => { if (f === page.mainFrame()) console.log(`[browser-diag ${t()}] navigated ${f.url()}`); });
  page.on("crash", () => console.log(`[browser-diag ${t()}] PAGE CRASH`));
  page.on("worker", (w) => { console.log(`[browser-diag ${t()}] worker ${w.url()}`); w.on("close", () => console.log(`[browser-diag ${t()}] worker closed ${w.url()}`)); });
}
