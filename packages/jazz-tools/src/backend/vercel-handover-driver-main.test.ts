// The handover driver's Sandbox API wrapper (vercel-handover-driver-main.ts):
// a handover outlives any one token, so every call after a fresher token
// came goes through a handle fetched with that token.
import { describe, expect, it } from "vitest";
import { apiSandbox } from "./vercel-handover-driver-main.js";

describe("vercel() handover driver's API wrapper", () => {
  it("fetches its handle again with a fresher token before the next call", async () => {
    let token = "a";
    const gets: string[] = [];
    const extended: string[] = [];
    const handle = (by: string) =>
      ({
        status: "running",
        currentSession: () => ({
          startedAt: new Date(0),
          timeout: 60_000,
          extendTimeout: async (ms: number) => {
            extended.push(`${by} ${ms}`);
          },
        }),
        readFileToBuffer: async () => Buffer.from(by),
      }) as never;
    const sbx = await apiSandbox(
      () => ({ token, teamId: "team_x", projectId: "prj_y" }),
      "core",
      undefined,
      async (params) => {
        gets.push(
          `${(params as { token: string }).token} ${(params as { teamId: string }).teamId}`,
        );
        return handle((params as { token: string }).token);
      },
    );
    expect((await sbx.readFileToBuffer({ path: "/x" }))?.toString()).toBe("a");
    await sbx.currentSession().extendTimeout(1000);
    // A fresher token came.
    token = "b";
    await sbx.currentSession().extendTimeout(2000);
    expect((await sbx.readFileToBuffer({ path: "/x" }))?.toString()).toBe("b");
    expect(gets).toEqual(["a team_x", "b team_x"]);
    expect(extended).toEqual(["a 1000", "b 2000"]);
  });

  it("fails a call whose credentials ran out, saying so", async () => {
    let left = true;
    const sbx = await apiSandbox(
      () => {
        if (!left) throw new Error("no Vercel API token is left (only backend requests bring one)");
        return { token: "a" };
      },
      "core",
      undefined,
      async () => ({ status: "running", readFileToBuffer: async () => null }) as never,
    );
    left = false;
    await expect(sbx.readFileToBuffer({ path: "/x" })).rejects.toThrow(
      /no Vercel API token is left/,
    );
  });
});
