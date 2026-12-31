import { describe, expect, test } from "vitest";
import {
  ALBUM_TRACK_LIMIT,
  JazzRecordPlayerStore,
  PLAYLIST_WINDOW_LIMIT,
  PLAYLIST_WINDOW_OFFSET,
} from "../src/record-player.js";

describe("RecordPlayer scenario receipt", () => {
  test("creates an audio-bearing track with the public streaming mutation", async () => {
    let captured: unknown;
    const db = {
      insertStreaming: async (_table: unknown, data: unknown) => {
        captured = data;
        return { value: { id: "track-1" } };
      },
    };
    const audio = (async function* () {
      yield new Uint8Array([0x52, 0x50]);
    })();

    const id = await new JazzRecordPlayerStore(db as never).createTrackWithAudio(
      {
        albumId: "album-1",
        title: "Track one",
        ordinal: 1,
        durationMs: 180_000,
      },
      audio,
    );

    expect(id).toBe("track-1");
    expect(captured).toMatchObject({
      album_id: "album-1",
      audio_bytes: audio,
    });
  });

  test("declares bounded metadata and playlist query contracts", () => {
    expect(ALBUM_TRACK_LIMIT).toBe(32);
    expect(PLAYLIST_WINDOW_OFFSET).toBe(8);
    expect(PLAYLIST_WINDOW_LIMIT).toBe(16);
  });

  test("browses metadata without selecting streamed audio", async () => {
    let capturedQuery: { _build(): string } | undefined;
    const db = {
      all: async (query: { _build(): string }) => {
        capturedQuery = query;
        return [
          {
            id: "track-1",
            album_id: "album-1",
            title: "Metadata only",
            ordinal: 0,
            duration_ms: 1,
          },
        ];
      },
    };

    await expect(new JazzRecordPlayerStore(db as never).tracksForAlbum("album-1")).resolves.toEqual(
      [
        {
          id: "track-1",
          albumId: "album-1",
          title: "Metadata only",
          ordinal: 0,
          durationMs: 1,
        },
      ],
    );

    // The query the app asks for: metadata columns only, never `audio_bytes`.
    const query = JSON.parse(capturedQuery!._build());
    expect(query.table).toBe("tracks");
    expect(query.conditions).toEqual([{ column: "album_id", op: "eq", value: "album-1" }]);
    expect(query.select).toEqual(["id", "album_id", "title", "ordinal", "duration_ms"]);
    expect(query.orderBy).toEqual([["ordinal", "asc"]]);
    expect(query.limit).toBe(ALBUM_TRACK_LIMIT);
  });

  test("browses a playlist in the requested bounded window", async () => {
    let capturedQuery: { _build(): string } | undefined;
    let capturedOptions: unknown;
    const db = {
      all: async (query: { _build(): string }, options: unknown) => {
        capturedQuery = query;
        capturedOptions = options;
        return [];
      },
    };

    await expect(
      new JazzRecordPlayerStore(db as never).playlistWindow(
        "playlist-1",
        PLAYLIST_WINDOW_OFFSET,
        2,
      ),
    ).resolves.toEqual([]);

    expect(capturedOptions).toEqual({ tier: "local-first", firstLoadRemoteWaitMs: 5_000 });
    const query = JSON.parse(capturedQuery!._build());
    expect(query.table).toBe("playlist_entries");
    expect(query.conditions).toEqual([{ column: "playlist_id", op: "eq", value: "playlist-1" }]);
    expect(query.orderBy).toEqual([["position", "asc"]]);
    expect(query.offset).toBe(PLAYLIST_WINDOW_OFFSET);
    expect(query.limit).toBe(2);
  });
});
