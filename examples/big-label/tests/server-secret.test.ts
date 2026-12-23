import { afterEach, describe, expect, it, vi } from "vitest";
import { serverSecret } from "../src/lib/server-secret.js";

afterEach(() => {
  vi.unstubAllEnvs();
});

describe("serverSecret", () => {
  it("accepts an injected production secret but never has a production fallback", () => {
    vi.stubEnv("NODE_ENV", "production");
    vi.stubEnv("BETTER_AUTH_SECRET", "injected-production-secret");
    expect(serverSecret("BETTER_AUTH_SECRET", "development-fixture")).toBe(
      "injected-production-secret",
    );

    vi.stubEnv("BETTER_AUTH_SECRET", undefined);
    expect(() => serverSecret("BETTER_AUTH_SECRET", "development-fixture")).toThrow(
      "BETTER_AUTH_SECRET must be configured in production",
    );
  });

  it("keeps deterministic fixtures limited to non-production runs", () => {
    vi.stubEnv("NODE_ENV", "test");
    vi.stubEnv("BETTER_AUTH_SECRET", undefined);
    expect(serverSecret("BETTER_AUTH_SECRET", "development-fixture")).toBe("development-fixture");
  });
});
