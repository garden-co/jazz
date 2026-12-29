/**
 * How long an app may take to start before it counts as stuck. Its first start
 * in a run loads Jazz's worker and WASM from the test server, which takes as
 * long as that server does; Jazz reports its own failures well before this.
 */
const STUCK_AFTER_MS = 25_000;

/**
 * Wait until an app mounted in `container` shows `selector`. While Jazz
 * starts, `<JazzProvider>` shows its loading view; if it can't start, it shows
 * an alert, and this rejects at once with the alert's text. (React's default
 * alert is a general message.) An app without a provider has no alert: its own
 * start has to reject, or this waits until the app counts as stuck.
 */
export async function appReady(container: HTMLElement, selector: string): Promise<void> {
  const deadline = Date.now() + STUCK_AFTER_MS;
  while (container.querySelector(selector) === null) {
    const alert = container.querySelector('[role="alert"]');
    if (alert) throw new Error(`The app failed to start: ${alert.textContent}`);
    if (Date.now() >= deadline) {
      throw new Error(
        `The app didn't show ${selector} within ${STUCK_AFTER_MS}ms; it shows: ${container.textContent || "nothing"}`,
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}
