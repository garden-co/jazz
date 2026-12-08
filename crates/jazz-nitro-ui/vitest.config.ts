import { defineConfig } from "vitest/config";

export default defineConfig({
  // jazz-rn publishes built files; in the workspace, test against its sources.
  resolve: { conditions: ["source"] },
  ssr: { resolve: { conditions: ["source"] } },
});
