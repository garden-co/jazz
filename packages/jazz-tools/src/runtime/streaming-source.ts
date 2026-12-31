import type { StreamingValueSource } from "./client.js";

/** Cancel unfinished browser streams and close async generators on failure. */
export async function* streamingChunks(
  source: StreamingValueSource,
): AsyncGenerator<Uint8Array | string> {
  const readable = source as ReadableStream<Uint8Array | string>;
  if (typeof readable.getReader !== "function") {
    const iterator = (source as AsyncIterable<Uint8Array | string>)[Symbol.asyncIterator]();
    let completed = false;
    try {
      while (true) {
        const result = await iterator.next();
        if (result.done) {
          completed = true;
          return;
        }
        yield result.value;
      }
    } finally {
      if (!completed) {
        try {
          void Promise.resolve(iterator.return?.()).catch(() => undefined);
        } catch {
          // Cleanup cannot replace the source/consumer failure or delay publication abort.
        }
      }
    }
  }
  const reader = readable.getReader();
  let completed = false;
  try {
    while (true) {
      const result = await reader.read();
      if (result.done) {
        completed = true;
        return;
      }
      yield result.value;
    }
  } finally {
    if (!completed) {
      // Application cancellation must not delay upload abort or transaction cleanup.
      try {
        void Promise.resolve(reader.cancel()).catch(() => undefined);
      } catch {
        // Preserve the source/consumer failure even for a synchronous cancellation failure.
      }
    }
    reader.releaseLock();
  }
}

/** `source`, calling `silent` each time it sends nothing for `ms`. */
export function noticeSilence(
  source: StreamingValueSource,
  ms: number,
  silent: () => void,
): StreamingValueSource {
  type Chunk = Uint8Array | string;
  const watch = <T>(read: Promise<T>): Promise<T> => {
    const timer = setTimeout(silent, ms);
    return read.finally(() => clearTimeout(timer));
  };
  // Each call goes straight through: a generator would hold a cancellation
  // back until the pending read settles.
  const readable = source as ReadableStream<Chunk>;
  if (typeof readable.getReader === "function") {
    return {
      getReader: () => {
        const reader = readable.getReader();
        return {
          read: () => watch(reader.read()),
          cancel: () => reader.cancel(),
          releaseLock: () => reader.releaseLock(),
        };
      },
    } as unknown as StreamingValueSource;
  }
  return {
    [Symbol.asyncIterator]: () => {
      const iterator = (source as AsyncIterable<Chunk>)[Symbol.asyncIterator]();
      return {
        next: () => watch(Promise.resolve(iterator.next())),
        return: async () => (await iterator.return?.()) ?? { done: true, value: undefined },
      };
    },
  };
}
