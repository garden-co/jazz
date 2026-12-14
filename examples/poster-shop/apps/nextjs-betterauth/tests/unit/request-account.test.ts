import type { BackendClientSession, Jazz } from "jazz-tools/backend";
import { expect, it, vi } from "vitest";
import { verifiedRequest } from "../../src/lib/request-account.js";

const request = () => new Request("https://posters.test/api/bootstrap", { method: "POST" });

it("returns the caller's account, claims and attributed backend db", async () => {
  const db = {};
  const session = {
    user: "account-1",
    identity: { issuer: "jazz:backend", subject: "user-1" },
    authMode: "external",
    claims: { name: "Ada" },
  };
  const jazz = { sessionFor: vi.fn().mockResolvedValue(session) } as unknown as Jazz;
  const withAttribution = vi.fn().mockResolvedValue(db);
  const client = { withAttribution } as unknown as BackendClientSession;
  expect(await verifiedRequest(jazz, client, request())).toEqual({
    accountId: "account-1",
    claims: { name: "Ada" },
    db,
  });
  expect(withAttribution).toHaveBeenCalledWith(session);
});

it("returns null when signed out or missing an account, without opening a db", async () => {
  const withAttribution = vi.fn();
  const jazz = { sessionFor: vi.fn().mockResolvedValue(null) } as unknown as Jazz;
  const client = { withAttribution } as unknown as BackendClientSession;
  expect(await verifiedRequest(jazz, client, request())).toBeNull();
  expect(withAttribution).not.toHaveBeenCalled();
});

it("rethrows backend failures instead of reporting them as signed out", async () => {
  const error = new Error("sync server unreachable");
  const jazz = { sessionFor: vi.fn().mockRejectedValue(error) } as unknown as Jazz;
  const client = { withAttribution: vi.fn() } as unknown as BackendClientSession;
  await expect(verifiedRequest(jazz, client, request())).rejects.toBe(error);
});
