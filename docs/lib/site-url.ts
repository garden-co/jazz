/**
 * The site's origin, for absolute URLs (og:image, RSS). Builds made with the
 * Vercel CLI on another machine don't get VERCEL_PROJECT_PRODUCTION_URL, so a
 * production build falls back to jazz.tools rather than localhost.
 */
export const siteUrl =
  process.env.NEXT_PUBLIC_SITE_URL ??
  (process.env.VERCEL_PROJECT_PRODUCTION_URL
    ? `https://${process.env.VERCEL_PROJECT_PRODUCTION_URL}`
    : process.env.NODE_ENV === "production"
      ? "https://jazz.tools"
      : "http://localhost:3000");
