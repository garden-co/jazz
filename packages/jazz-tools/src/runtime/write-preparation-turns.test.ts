import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { limitTurns, ownerPreparation, takePreparationTurn } from "./write-preparation.js";

beforeEach(() => void vi.useFakeTimers());
afterEach(() => void vi.useRealTimers());

/** Whether a write made on `client` now has run by the time asked. */
function later(client: object) {
  const seen = { ran: false };
  void ownerPreparation(client).run(() => void (seen.ran = true));
  return seen;
}

it("a turn holds later writes until it ends, however long that takes", async () => {
  const client = {};
  const turn = takePreparationTurn(client);
  const write = later(client);
  await vi.advanceTimersByTimeAsync(60_000);
  expect(write.ran).toBe(false);
  turn.end();
  await vi.advanceTimersByTimeAsync(0);
  expect(write.ran).toBe(true);
});

it("after a hand-over, turns nobody answers hold later writes for two seconds in all", async () => {
  const client = {};
  takePreparationTurn(client);
  takePreparationTurn(client);
  takePreparationTurn(client);
  const write = later(client);
  await vi.advanceTimersByTimeAsync(1);
  limitTurns(client);
  await vi.advanceTimersByTimeAsync(1_900);
  expect(write.ran).toBe(false);
  await vi.advanceTimersByTimeAsync(200);
  expect(write.ran).toBe(true);
});

it("a turn that starts after the hand-over gets the same two seconds", async () => {
  const client = {};
  let finish!: () => void;
  void ownerPreparation(client).run(() => new Promise<void>((resolve) => (finish = resolve)));
  takePreparationTurn(client);
  const write = later(client);
  limitTurns(client);
  await vi.advanceTimersByTimeAsync(10_000);
  finish();
  await vi.advanceTimersByTimeAsync(1_900);
  expect(write.ran).toBe(false);
  await vi.advanceTimersByTimeAsync(200);
  expect(write.ran).toBe(true);
});

it("a turn that ends in time leaves the next one its own two seconds", async () => {
  const client = {};
  const first = takePreparationTurn(client);
  takePreparationTurn(client);
  const write = later(client);
  await vi.advanceTimersByTimeAsync(0);
  limitTurns(client);
  await vi.advanceTimersByTimeAsync(1_500);
  first.end();
  await vi.advanceTimersByTimeAsync(1_500);
  expect(write.ran).toBe(false);
  await vi.advanceTimersByTimeAsync(600);
  expect(write.ran).toBe(true);
});
