import { describe, expect, test } from "vitest";
import {
  decodeNativeForegroundResponse,
  encodeNativeForegroundCommand,
  type NativeForegroundCommand,
} from "jazz-rn/relay";
import { decodeCommandInRust, rustResponseCorpus } from "./native-platform.js";

// Codec tests intentionally inspect native wire semantics: row results alone
// cannot reveal field/ordinal drift between the installed host and OTA bundle.
const txId = Uint8Array.from({ length: 16 }, () => 7);
const optionsJson = '{"readTier":"local","view":{"head":"main"}}';
const cases: [string, unknown, unknown][] = [
  [
    "graceful shutdown",
    { type: "waitForPendingWrites", tier: "core" },
    { WaitForPendingWrites: { tier: "core" } },
  ],
  [
    "insert advice",
    {
      type: "permissionAdvice",
      action: { type: "insert", table: "t", cells: Uint8Array.of(1, 2) },
    },
    { PermissionAdvice: { action: { Insert: { table: "t", cells: [1, 2] } } } },
  ],
  [
    "read advice",
    { type: "permissionAdvice", action: { type: "read", table: "t", rowId: txId } },
    { PermissionAdvice: { action: { Read: { table: "t", row: [...txId] } } } },
  ],
  [
    "update advice",
    {
      type: "permissionAdvice",
      action: { type: "update", table: "t", rowId: txId, patch: Uint8Array.of(1, 2) },
    },
    { PermissionAdvice: { action: { Update: { table: "t", row: [...txId], patch: [1, 2] } } } },
  ],
  [
    "delete advice",
    { type: "permissionAdvice", action: { type: "delete", table: "t", rowId: txId } },
    { PermissionAdvice: { action: { Delete: { table: "t", row: [...txId] } } } },
  ],
  [
    "relation read",
    {
      type: "all",
      query: Uint8Array.of(0x4a, 0x52, 0x51, 0x01, 0x00),
      optionsJson,
    },
    {
      All: {
        query: [0x4a, 0x52, 0x51, 0x01, 0x00],
        options_json: optionsJson,
        transaction: null,
      },
    },
  ],

  ["probe", "probe", "Probe"],
  [
    "serializable transaction",
    { type: "beginTransaction", kind: "serializable" },
    { BeginTransaction: { kind: "Exclusive" } },
  ],
  [
    "read without transaction",
    { type: "all", query: Uint8Array.of(128), optionsJson },
    { All: { query: [128], options_json: optionsJson, transaction: null } },
  ],
  [
    "relation transaction",
    {
      type: "all",
      query: Uint8Array.of(1),
      optionsJson,
      transaction: 256,
    },
    { All: { query: [1], options_json: optionsJson, transaction: 256 } },
  ],
  [
    "subscription",
    { type: "subscribe", query: Uint8Array.of(128), optionsJson },
    { Subscribe: { query: [128], options_json: optionsJson } },
  ],
  [
    "settlement",
    { type: "waitForTransaction", txId, tier: "core" },
    { WaitForTransaction: { tx_id: [...txId], tier: "core", observe_only: false } },
  ],
  [
    "observe-only settlement",
    { type: "waitForTransaction", txId, tier: "core", observeOnly: true },
    { WaitForTransaction: { tx_id: [...txId], tier: "core", observe_only: true } },
  ],
  [
    "restore",
    {
      type: "stageMutation",
      transaction: 256,
      mutation: "restore",
      table: "records",
      rowId: txId,
      cells: Uint8Array.of(1, 2),
      optionsJson: "{}",
    },
    {
      StageMutation: {
        transaction: 256,
        mutation: "Restore",
        table: "records",
        row_id: [...txId],
        cells: [1, 2],
        options_json: "{}",
      },
    },
  ],
  [
    "direct queued mutation",
    {
      type: "directMutation",
      mutation: "insert",
      table: "records",
      cells: Uint8Array.of(1, 2),
      optionsJson: "{}",
    },
    {
      DirectMutation: {
        mutation: "Insert",
        table: "records",
        row_id: null,
        cells: [1, 2],
        options_json: "{}",
      },
    },
  ],
  ["disconnect", { type: "disconnectNativeUpstream" }, "DisconnectNativeUpstream"],
  ["reconnect", { type: "reconnectNativeUpstream" }, "ReconnectNativeUpstream"],
  ["status", { type: "nativeConnectionStatus" }, "NativeConnectionStatus"],
  ["metadata", { type: "nativeSessionMetadata" }, "NativeSessionMetadata"],
  ["pending uploads", { type: "pendingUploadCount" }, "PendingUploadCount"],
  ["upload status", { type: "uploadStatus" }, "UploadStatus"],
];

describe("RN Rust/TypeScript foreground codec contract", () => {
  test.each(cases)("%s preserves Rust semantic fields", (_name, command, expected) => {
    const bytes = encodeNativeForegroundCommand(command as NativeForegroundCommand);
    expect(decodeCommandInRust(bytes)).toEqual(expected);
    expect(() => decodeCommandInRust(Uint8Array.from([...bytes, 0]))).toThrow();
  });

  test("Rust-produced responses decode through the production reader", () => {
    const responses = rustResponseCorpus();
    expect(responses.map(decodeNativeForegroundResponse)).toEqual([
      { type: "permissionAdvice", advice: "allowed" },
      { type: "permissionAdvice", advice: "denied" },
      { type: "permissionAdvice", advice: "unknown" },
      { type: "pending", operation: 256 },
      { type: "operationError", reason: "codec boundary: λ" },
      { type: "operationError", code: "query", reason: "Query: unknown table λ" },
      {
        type: "operationError",
        code: "write_rejected",
        reasonName: "authorization_denied",
        reason: "WriteRejected: authorization_denied: λ",
      },
      { type: "transactionSettled", txId },
      {
        type: "nativeConnectionStatus",
        configured: true,
        explicitlyOffline: false,
        connected: true,
        authRejected: null,
      },
      {
        type: "nativeConnectionStatus",
        configured: true,
        explicitlyOffline: false,
        connected: false,
        authRejected: "bearer expired: λ",
      },
      {
        type: "nativeSessionMetadata",
        node: new Uint8Array(16).fill(9),
        registryAuthority: "https://registry.example",
        accountId: "07070707-0707-0707-0707-070707070707",
        issuer: "fixture-issuer",
        userId: "fixture-user",
      },
      {
        type: "rows",
        rows: Uint8Array.of(9, 8),
        unreadable: '[{"table":"notes","id":"λ","column":null,"code":"key-pending"}]',
      },
      {
        type: "subscriptionEvents",
        events: [
          {
            type: "delta",
            reset: true,
            settled: false,
            tier: "Local",
            delta: Uint8Array.of(7),
            unreadable: '[{"table":"notes","id":"λ","column":"body","code":"key-unavailable"}]',
          },
        ],
      },
      { type: "rows", rows: Uint8Array.of(9, 8), answeredAt: 1_843_405_235_200_000 },
    ]);
    for (const response of responses) {
      expect(() =>
        decodeNativeForegroundResponse(response.subarray(0, response.length - 1)),
      ).toThrow();
      expect(() => decodeNativeForegroundResponse(Uint8Array.from([...response, 0]))).toThrow();
    }
  });

  test("the appended pending upload count answer decodes", () => {
    // Pinned by `pending_upload_count_has_pinned_bytes_and_answers` in Rust.
    expect(decodeNativeForegroundResponse(Uint8Array.of(29, 172, 2))).toEqual({
      type: "pendingUploadCount",
      count: 300,
    });
    expect(() => decodeNativeForegroundResponse(Uint8Array.of(29))).toThrow();
    expect(() => decodeNativeForegroundResponse(Uint8Array.of(29, 172, 2, 0))).toThrow();
  });

  test("the appended upload status answer decodes", () => {
    // Pinned by `upload_status_has_pinned_bytes_and_answers` in Rust.
    expect(decodeNativeForegroundResponse(Uint8Array.of(30, 2, 123, 125))).toEqual({
      type: "uploadStatus",
      statusJson: "{}",
    });
    expect(() => decodeNativeForegroundResponse(Uint8Array.of(30))).toThrow();
    expect(() => decodeNativeForegroundResponse(Uint8Array.of(30, 2, 123, 125, 0))).toThrow();
  });

  test("noncanonical Rust request encodings fail closed", () => {
    expect(() => decodeCommandInRust(Uint8Array.of(32, 4))).toThrow();
    expect(() => decodeNativeForegroundResponse(Uint8Array.of(24, 3))).toThrow();
    expect(() => decodeCommandInRust(Uint8Array.of(128, 0))).toThrow();
    expect(() => decodeCommandInRust(Uint8Array.of(255))).toThrow();
    expect(() => decodeCommandInRust(Uint8Array.of(18, 1, 0, 2))).toThrow();
  });
  test("permission advice command and result ordinals are frozen", () => {
    for (const [index, [, command]] of cases
      .filter(
        ([, command]) =>
          typeof command === "object" &&
          command !== null &&
          "type" in command &&
          command.type === "permissionAdvice",
      )
      .entries()) {
      expect([
        ...encodeNativeForegroundCommand(command as NativeForegroundCommand).subarray(0, 2),
      ]).toEqual([32, index]);
    }
    expect(
      rustResponseCorpus()
        .slice(0, 3)
        .map((bytes) => [...bytes]),
    ).toEqual([
      [24, 0],
      [24, 1],
      [24, 2],
    ]);
  });
});
