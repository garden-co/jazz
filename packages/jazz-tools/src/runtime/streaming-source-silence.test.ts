import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { noticeSilence, streamingChunks } from "./streaming-source.js";

beforeEach(() => void vi.useFakeTimers());
afterEach(() => void vi.useRealTimers());

const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

it("a stream that keeps sending is never silent, however long it takes", async () => {
  const silent = vi.fn();
  const source = (async function* () {
    for (let sent = 0; sent < 5; sent++) {
      await pause(1_500);
      yield `${sent}`;
    }
  })();
  const received: unknown[] = [];
  const reading = (async () => {
    for await (const chunk of streamingChunks(noticeSilence(source, 2_000, silent)))
      received.push(chunk);
  })();
  await vi.advanceTimersByTimeAsync(10_000);
  await reading;
  expect(received).toEqual(["0", "1", "2", "3", "4"]);
  expect(silent).not.toHaveBeenCalled();
  expect(vi.getTimerCount()).toBe(0);
});

it("says so once a stream sent nothing for that long, and still reads on", async () => {
  const silent = vi.fn();
  const source = (async function* () {
    await pause(5_000);
    yield "late";
  })();
  const reading = streamingChunks(noticeSilence(source, 2_000, silent)).next();
  await vi.advanceTimersByTimeAsync(1_900);
  expect(silent).not.toHaveBeenCalled();
  await vi.advanceTimersByTimeAsync(200);
  expect(silent).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(3_000);
  expect(await reading).toEqual({ done: false, value: "late" });
});

it("passes a cancellation and a failure on to the source", async () => {
  const cancelled = vi.fn();
  const readable = new ReadableStream<string>({
    pull: (controller) => controller.enqueue("one"),
    cancel: cancelled,
  });
  const chunks = streamingChunks(noticeSilence(readable as never, 2_000, () => {}));
  await chunks.next();
  await chunks.return(undefined);
  expect(cancelled).toHaveBeenCalledTimes(1);

  const broken = (async function* (): AsyncGenerator<string> {
    throw new Error("the stream broke");
  })();
  await expect(streamingChunks(noticeSilence(broken, 2_000, () => {})).next()).rejects.toThrow(
    "the stream broke",
  );
  expect(vi.getTimerCount()).toBe(0);
});
