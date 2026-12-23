// A guest can't state its own founding to the core: only the one the backend
// checked and wrote at the top level reaches a thin session's proof.
import { expect, it } from "vitest";
import { takeStatedFounding } from "./stated-founding.js";
import { guestProof } from "./thin-session-client.js";

const APP_ID = "0e3b8a6e-5c0d-4c51-9a4f-0d8a7f1f9b21";
const OTHER = "9f0c2d61-3a5b-4c7e-8d1f-2b6a4e9c7d30";
const token = `e30.${btoa(JSON.stringify({ iss: "urn:jazz:local-first", sub: "s", aud: "https://app.example.com/jazz" }))}.sig`;

it("reads the guest's founding from auth alone and drops a top-level copy the client stated", () => {
  const auth: Record<string, unknown> = { jwt_token: token, local_first_founding: APP_ID };
  const prelude: Record<string, unknown> = { auth, local_first_founding: OTHER };
  expect(takeStatedFounding(prelude, auth)).toBe(APP_ID);
  expect(prelude).not.toHaveProperty("local_first_founding");
  expect(auth).not.toHaveProperty("local_first_founding");
});

it("a client's top-level founding alone, with none in auth, states nothing", () => {
  const auth: Record<string, unknown> = { jwt_token: token };
  const prelude: Record<string, unknown> = { auth, local_first_founding: OTHER };
  expect(takeStatedFounding(prelude, auth)).toBeUndefined();
  expect(prelude).not.toHaveProperty("local_first_founding");
});

it("a thin session's proof takes the vouched top-level founding, never the guest's copy in auth", () => {
  expect(guestProof(token, "author", APP_ID)).toMatchObject({ founding: APP_ID });
  // The admitted prelude's `auth` may still name one; only the top level counts.
  expect(guestProof(token, "author", undefined)).not.toHaveProperty("founding");
});
