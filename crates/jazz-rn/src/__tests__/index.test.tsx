it("encodes the transfer commands and decodes their answers with the native relay's pinned bytes", () => {
  const relay = loadRelay(null);
  // Pinned beside transfer_commands_have_pinned_bytes_and_answer.
  expect(relay.encodeNativeForegroundCommand({ type: "transfers" })).toEqual(Uint8Array.of(48));
  expect(relay.encodeNativeForegroundCommand({ type: "drainTransfers" })).toEqual(
    Uint8Array.of(49),
  );
  const id = new Uint8Array(16).fill(0xab);
  expect(
    relay.encodeNativeForegroundCommand({
      type: "downloadProgress",
      table: "t",
      rowId: id,
      column: "c",
    }),
  ).toEqual(Uint8Array.of(50, 1, "t".charCodeAt(0), ...id, 1, "c".charCodeAt(0)));
  expect(
    relay.decodeNativeForegroundResponse(
      Uint8Array.of(41, 2, "[".charCodeAt(0), "]".charCodeAt(0)),
    ),
  ).toEqual({ type: "transfers", transfersJson: "[]" });
  expect(
    relay.decodeNativeForegroundResponse(
      Uint8Array.of(42, 2, "{".charCodeAt(0), "}".charCodeAt(0)),
    ),
  ).toEqual({ type: "progress", progressJson: "{}" });
});

it("encodes the keep-offline commands and decodes their answers with the native relay's pinned bytes", () => {
  const relay = loadRelay(null);
  // Pinned beside keep_offline_commands_have_pinned_bytes_and_keep_in_the_persistent_store.
  expect(
    relay.encodeNativeForegroundCommand({
      type: "keepOffline",
      query: Uint8Array.of(7),
      columns: ["c"],
    }),
  ).toEqual(Uint8Array.of(51, 1, 7, 1, 1, "c".charCodeAt(0)));
  expect(relay.encodeNativeForegroundCommand({ type: "releaseOffline", id: 3 })).toEqual(
    Uint8Array.of(52, 6),
  );
  expect(relay.encodeNativeForegroundCommand({ type: "keptProgress", id: 3 })).toEqual(
    Uint8Array.of(53, 6),
  );
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(43, 6))).toEqual({
    type: "keptOffline",
    id: 3,
  });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(44))).toEqual({
    type: "releasedOffline",
  });
});

type FixtureNativeRelay = {
  getAbiVersion(): number;
  execute(commandBase64: string): Promise<string>;
};

import { NATIVE_RELAY_ABI_V1 } from "../native-relay-abi";

const foregroundRuntimeGlobal = "__jazzNativeForegroundRuntimeV1";

type NativeForegroundCommand =
  | "probe"
  | "tick"
  | "close"
  | { type: "captureSnapshot" }
  | { type: "drainTickEvents" }
  | { type: "takeSlowQueryReport"; app?: string }
  | { type: "setSlowQueryThresholdMs"; ms: number }
  | { type: "deleteStore" }
  | { type: "pendingUploadRows"; table: string }
  | { type: "transfers" }
  | { type: "drainTransfers" }
  | { type: "downloadProgress"; table: string; rowId: Uint8Array; column: string }
  | { type: "keepOffline"; query: Uint8Array; columns: string[] }
  | { type: "releaseOffline"; id: number }
  | { type: "keptProgress"; id: number }
  | {
      type: "updateLargeValuesWithOptions";
      table: string;
      rowId: Uint8Array;
      patch: Uint8Array;
      descriptorsJson: string;
      optionsJson: string;
    }
  | {
      type: "all";
      query: Uint8Array;
      optionsJson: string;
      transaction?: number;
    }
  | { type: "poll"; operation: number }
  | { type: "cancel"; operation: number }
  | { type: "waitForTransaction"; txId: Uint8Array; tier: string; observeOnly?: boolean }
  | { type: "beginTransaction"; kind: "mergeable" | "serializable" }
  | {
      type: "insert";
      transaction: number;
      table: string;
      cells: Uint8Array;
      rowId?: Uint8Array;
    }
  | {
      type: "update";
      transaction: number;
      table: string;
      rowId: Uint8Array;
      patch: Uint8Array;
    }
  | {
      type: "upsert";
      transaction: number;
      table: string;
      rowId: Uint8Array;
      cells: Uint8Array;
    }
  | { type: "delete"; transaction: number; table: string; rowId: Uint8Array }
  | { type: "commitTransaction"; transaction: number }
  | { type: "rollbackTransaction"; transaction: number };

type RelayExports = {
  executeNativeRelayCommand(command: string): Promise<string>;
  installNativeForegroundRuntime(): {
    abiVersion: number;
    openAttached(capability: Uint8Array): {
      readonly supportsSnapshotCapture?: boolean;
      readonly supportsStoreWake?: boolean;
      execute(command: Uint8Array): Uint8Array;
      tick(): void;
      setWakeTrace?(enabled: boolean): void;
      close(): boolean;
    };
  };
  encodeNativeForegroundCommand(command: NativeForegroundCommand): Uint8Array;
  decodeNativeForegroundResponse(bytes: Uint8Array): unknown;
};

function foregroundFixture() {
  return {
    execute: jest.fn(() => Uint8Array.of(1)),
    tick: jest.fn(),
    close: jest.fn(() => true),
  };
}

function loadRelay(nativeRelay: FixtureNativeRelay | null) {
  jest.resetModules();
  jest.doMock("../NativeJazzRelay", () => ({
    __esModule: true,
    default: nativeRelay,
  }));
  // Each case supplies the native boundary before importing the wrapper. That
  // is the same one-time lookup Metro performs for an installed native build.
  return require("../relay") as RelayExports;
}

it.each([false, true])("encodes transaction wait observation mode %s", (observeOnly) => {
  const relay = loadRelay(null);
  expect(
    relay.encodeNativeForegroundCommand({
      type: "waitForTransaction",
      txId: new Uint8Array(16).fill(7),
      tier: "local",
      observeOnly,
    }),
  ).toEqual(
    Uint8Array.of(17, ...new Uint8Array(16).fill(7), 5, 108, 111, 99, 97, 108, observeOnly ? 1 : 0),
  );
});

afterEach(() => {
  delete (globalThis as Record<string, unknown>)[foregroundRuntimeGlobal];
  jest.resetModules();
  jest.dontMock("../NativeJazzRelay");
});

it("tells Expo Go and old development builds that a native artifact is required", async () => {
  const relay = loadRelay(null);

  await expect(relay.executeNativeRelayCommand("AA==")).rejects.toThrow(
    "install a matching native development or release build containing the Jazz relay artifact. Expo Go never includes it.",
  );
});

it("rejects an installed native build with an incompatible ABI before executing a command", async () => {
  const nativeRelay: FixtureNativeRelay = {
    getAbiVersion: () => NATIVE_RELAY_ABI_V1 + 1,
    execute: jest.fn(),
  };
  const relay = loadRelay(nativeRelay);

  await expect(relay.executeNativeRelayCommand("AA==")).rejects.toThrow(
    `Jazz native relay ABI ${NATIVE_RELAY_ABI_V1 + 1} is incompatible with JavaScript ABI ${NATIVE_RELAY_ABI_V1}..=${NATIVE_RELAY_ABI_V1}; install a matching native development or release build.`,
  );
  await expect(relay.executeNativeRelayCommand("AA==")).rejects.toMatchObject({
    name: "NativeRelayAbiMismatchError",
    code: "native-relay-abi-mismatch",
    nativeAbi: NATIVE_RELAY_ABI_V1 + 1,
  });
  expect(nativeRelay.execute).not.toHaveBeenCalled();
});

it("forwards opaque commands only after the embedded relay ABI matches", async () => {
  const nativeRelay: FixtureNativeRelay = {
    getAbiVersion: () => NATIVE_RELAY_ABI_V1,
    execute: jest.fn().mockResolvedValue("AQ=="),
  };
  const relay = loadRelay(nativeRelay);

  await expect(relay.executeNativeRelayCommand("AA==")).resolves.toBe("AQ==");
  expect(nativeRelay.execute).toHaveBeenCalledWith("AA==");
});

it("requires the matching bindings-installed foreground factory instead of attempting browser WASM", () => {
  const nativeRelay: FixtureNativeRelay = {
    getAbiVersion: () => NATIVE_RELAY_ABI_V1,
    execute: jest.fn(),
  };
  const relay = loadRelay(nativeRelay);

  expect(() => relay.installNativeForegroundRuntime()).toThrow(
    "Jazz native foreground runtime installation failed: the native build did not install a compatible JSI foreground engine. Install a matching native development or release build.",
  );
  expect(nativeRelay.execute).not.toHaveBeenCalled();
});

it("accepts only the matching capability-only JSI foreground factory", () => {
  const foreground = foregroundFixture();
  const openAttached = jest.fn(() => foreground);
  (globalThis as Record<string, unknown>)[foregroundRuntimeGlobal] = {
    abiVersion: NATIVE_RELAY_ABI_V1,
    openAttached,
  };
  const nativeRelay: FixtureNativeRelay = {
    getAbiVersion: () => NATIVE_RELAY_ABI_V1,
    execute: jest.fn(),
  };
  const relay = loadRelay(nativeRelay);

  const factory = relay.installNativeForegroundRuntime();

  expect(factory.abiVersion).toBe(NATIVE_RELAY_ABI_V1);
  const capability = new Uint8Array(32);
  expect(factory.openAttached(capability)).toMatchObject({
    execute: expect.any(Function),
    tick: expect.any(Function),
    close: expect.any(Function),
  });
  expect(openAttached).toHaveBeenCalledWith(capability);
  expect(nativeRelay.execute).not.toHaveBeenCalled();
});

it.each([undefined, false, true])(
  "forwards optional native capture support %s",
  (supportsSnapshotCapture) => {
    const foreground = { ...foregroundFixture(), supportsSnapshotCapture };
    const nativeRelay: FixtureNativeRelay = {
      getAbiVersion: () => NATIVE_RELAY_ABI_V1,
      execute: jest.fn(),
    };
    (globalThis as Record<string, unknown>)[foregroundRuntimeGlobal] = {
      abiVersion: NATIVE_RELAY_ABI_V1,
      openAttached: jest.fn(() => foreground),
    };
    const runtime = loadRelay(nativeRelay)
      .installNativeForegroundRuntime()
      .openAttached(new Uint8Array(32));
    expect(runtime.supportsSnapshotCapture).toBe(supportsSnapshotCapture === true);
    expect(runtime.execute(Uint8Array.of(0))).toEqual(Uint8Array.of(1));
    expect(foreground.execute).toHaveBeenCalledWith(Uint8Array.of(0));
  },
);

it.each([undefined, true])("forwards native store wake support %s", (supportsStoreWake) => {
  const foreground = { ...foregroundFixture(), supportsStoreWake, setTickScheduler: jest.fn() };
  (globalThis as Record<string, unknown>)[foregroundRuntimeGlobal] = {
    abiVersion: NATIVE_RELAY_ABI_V1,
    openAttached: jest.fn(() => foreground),
  };
  const runtime = loadRelay({
    getAbiVersion: () => NATIVE_RELAY_ABI_V1,
    execute: jest.fn(),
  })
    .installNativeForegroundRuntime()
    .openAttached(new Uint8Array(32));

  expect(runtime.supportsStoreWake).toBe(supportsStoreWake === true);
});

it("forwards the private wake trace switch only when the native handle provides it", () => {
  const setWakeTrace = jest.fn();
  const foreground = { ...foregroundFixture(), setWakeTrace };
  const nativeRelay: FixtureNativeRelay = {
    getAbiVersion: () => NATIVE_RELAY_ABI_V1,
    execute: jest.fn(),
  };
  (globalThis as Record<string, unknown>)[foregroundRuntimeGlobal] = {
    abiVersion: NATIVE_RELAY_ABI_V1,
    openAttached: jest.fn(() => foreground),
  };
  const runtime = loadRelay(nativeRelay)
    .installNativeForegroundRuntime()
    .openAttached(new Uint8Array(32));

  runtime.setWakeTrace?.(true);
  runtime.setWakeTrace?.(false);

  expect(setWakeTrace).toHaveBeenNthCalledWith(1, true);
  expect(setWakeTrace).toHaveBeenNthCalledWith(2, false);
});

it("keeps wake tracing absent for an older private native handle", () => {
  const nativeRelay: FixtureNativeRelay = {
    getAbiVersion: () => NATIVE_RELAY_ABI_V1,
    execute: jest.fn(),
  };
  (globalThis as Record<string, unknown>)[foregroundRuntimeGlobal] = {
    abiVersion: NATIVE_RELAY_ABI_V1,
    openAttached: jest.fn(foregroundFixture),
  };

  const runtime = loadRelay(nativeRelay)
    .installNativeForegroundRuntime()
    .openAttached(new Uint8Array(32));

  expect(runtime.setWakeTrace).toBeUndefined();
});

it("rejects a missing, malformed, or ABI-incompatible bindings-installed JSI foreground factory", () => {
  for (const factory of [
    undefined,
    {},
    { abiVersion: NATIVE_RELAY_ABI_V1 + 1, openAttached: () => foregroundFixture() },
  ]) {
    const nativeRelay: FixtureNativeRelay = {
      getAbiVersion: () => NATIVE_RELAY_ABI_V1,
      execute: jest.fn(),
    };
    if (factory !== undefined)
      (globalThis as Record<string, unknown>)[foregroundRuntimeGlobal] = factory;
    const relay = loadRelay(nativeRelay);

    expect(() => relay.installNativeForegroundRuntime()).toThrow(
      "Jazz native foreground runtime installation failed: the native build did not install a compatible JSI foreground engine. Install a matching native development or release build.",
    );
    delete (globalThis as Record<string, unknown>)[foregroundRuntimeGlobal];
  }
});

it("keeps malformed capability input out of the JSI foreground factory", () => {
  const openAttached = jest.fn(() => foregroundFixture());
  const nativeRelay: FixtureNativeRelay = {
    getAbiVersion: () => NATIVE_RELAY_ABI_V1,
    execute: jest.fn(),
  };
  (globalThis as Record<string, unknown>)[foregroundRuntimeGlobal] = {
    abiVersion: NATIVE_RELAY_ABI_V1,
    openAttached,
  };
  const relay = loadRelay(nativeRelay);
  const factory = relay.installNativeForegroundRuntime();

  for (const malformed of [new Uint8Array(31), new Uint8Array(33), [] as unknown as Uint8Array]) {
    expect(() => factory.openAttached(malformed)).toThrow(
      "Jazz native foreground runtime requires a 32-byte admitted capability",
    );
  }
  expect(openAttached).not.toHaveBeenCalled();

  const admitted = new Uint8Array(32);
  factory.openAttached(admitted);
  expect(openAttached).toHaveBeenCalledWith(admitted);
});

it("encodes the append-only branch-view partial-value update as the Rust codec pins it", () => {
  const relay = loadRelay({
    getAbiVersion: () => NATIVE_RELAY_ABI_V1,
    execute: jest.fn(),
  });
  const ascii = (text: string) => [...text].map((char) => char.charCodeAt(0));
  // Pinned by jazz-native-relay's `large_value_options_codec` test.
  expect(
    relay.encodeNativeForegroundCommand({
      type: "updateLargeValuesWithOptions",
      table: "docs",
      rowId: new Uint8Array(16).fill(0x11),
      patch: Uint8Array.of(9),
      descriptorsJson: "[]",
      optionsJson: "{}",
    }),
  ).toEqual(
    Uint8Array.from([
      47,
      4,
      ...ascii("docs"),
      ...new Array<number>(16).fill(0x11),
      1,
      9,
      2,
      ...ascii("[]"),
      2,
      ...ascii("{}"),
    ]),
  );
});

it("uses the compact canonical byte vocabulary for the foreground NativeDb slice", () => {
  const relay = loadRelay({
    getAbiVersion: () => NATIVE_RELAY_ABI_V1,
    execute: jest.fn(),
  });

  expect(relay.encodeNativeForegroundCommand("probe")).toEqual(Uint8Array.of(0));
  expect(relay.encodeNativeForegroundCommand("tick")).toEqual(Uint8Array.of(1));
  expect(relay.encodeNativeForegroundCommand("close")).toEqual(Uint8Array.of(6));
  expect(relay.encodeNativeForegroundCommand({ type: "captureSnapshot" })).toEqual(
    Uint8Array.of(34),
  );
  expect(relay.encodeNativeForegroundCommand({ type: "drainTickEvents" })).toEqual(
    Uint8Array.of(35),
  );
  expect(
    relay.encodeNativeForegroundCommand({
      type: "all",
      query: Uint8Array.of(1, 2),
      optionsJson: "{}",
    }),
  ).toEqual(Uint8Array.of(2, 2, 1, 2, 2, 123, 125, 0));
  expect(relay.encodeNativeForegroundCommand({ type: "poll", operation: 129 })).toEqual(
    Uint8Array.of(7, 129, 1),
  );
  expect(relay.encodeNativeForegroundCommand({ type: "cancel", operation: 129 })).toEqual(
    Uint8Array.of(8, 129, 1),
  );
  expect(
    relay.encodeNativeForegroundCommand({
      type: "beginTransaction",
      kind: "mergeable",
    }),
  ).toEqual(Uint8Array.of(9, 0));
  expect(
    relay.encodeNativeForegroundCommand({
      type: "beginTransaction",
      kind: "serializable",
    }),
  ).toEqual(Uint8Array.of(9, 1));
  expect(
    relay.encodeNativeForegroundCommand({
      type: "insert",
      transaction: 3,
      table: "todos",
      cells: Uint8Array.of(1, 2),
      rowId: undefined,
    }),
  ).toEqual(Uint8Array.of(10, 3, 5, 116, 111, 100, 111, 115, 2, 1, 2, 0));
  expect(
    relay.encodeNativeForegroundCommand({
      type: "update",
      transaction: 3,
      table: "todos",
      rowId: new Uint8Array(16).fill(7),
      patch: Uint8Array.of(9),
    }),
  ).toEqual(
    Uint8Array.from([11, 3, 5, 116, 111, 100, 111, 115, ...new Uint8Array(16).fill(7), 1, 9]),
  );
  expect(
    relay.encodeNativeForegroundCommand({
      type: "upsert",
      transaction: 3,
      table: "todos",
      rowId: new Uint8Array(16).fill(8),
      cells: Uint8Array.of(9),
    }),
  ).toEqual(
    Uint8Array.from([12, 3, 5, 116, 111, 100, 111, 115, ...new Uint8Array(16).fill(8), 1, 9]),
  );
  expect(
    relay.encodeNativeForegroundCommand({
      type: "delete",
      transaction: 3,
      table: "todos",
      rowId: new Uint8Array(16).fill(9),
    }),
  ).toEqual(Uint8Array.from([13, 3, 5, 116, 111, 100, 111, 115, ...new Uint8Array(16).fill(9)]));
  expect(
    relay.encodeNativeForegroundCommand({
      type: "commitTransaction",
      transaction: 129,
    }),
  ).toEqual(Uint8Array.of(14, 129, 1));
  expect(
    relay.encodeNativeForegroundCommand({
      type: "rollbackTransaction",
      transaction: 129,
    }),
  ).toEqual(Uint8Array.of(15, 129, 1));
  expect(() =>
    relay.encodeNativeForegroundCommand({
      type: "beginTransaction",
      kind: "neither",
    } as unknown as NativeForegroundCommand),
  ).toThrow("Jazz native foreground transaction kind must be mergeable or serializable");
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(0, NATIVE_RELAY_ABI_V1))).toEqual({
    type: "probe",
    abiVersion: NATIVE_RELAY_ABI_V1,
  });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(1))).toEqual({
    type: "ticked",
  });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(6, 1))).toEqual({
    type: "closed",
    closed: true,
  });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(7, 129, 1))).toEqual({
    type: "pending",
    operation: 129,
  });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(8, 4, 111, 111, 112, 115))).toEqual({
    type: "operationError",
    reason: "oops",
  });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(9, 1))).toEqual({
    type: "cancelled",
    cancelled: true,
  });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(10, 129, 1))).toEqual({
    type: "transactionOpened",
    transaction: 129,
  });
  expect(
    relay.decodeNativeForegroundResponse(Uint8Array.from([11, ...new Uint8Array(16).fill(3)])),
  ).toEqual({
    type: "inserted",
    rowId: new Uint8Array(16).fill(3),
  });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(12))).toEqual({
    type: "mutationStaged",
  });
  expect(
    relay.decodeNativeForegroundResponse(Uint8Array.from([13, ...new Uint8Array(16).fill(4)])),
  ).toEqual({
    type: "transactionCommitted",
    txId: new Uint8Array(16).fill(4),
  });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(14, 1))).toEqual({
    type: "transactionRolledBack",
    rolledBack: true,
  });
  expect(() => relay.decodeNativeForegroundResponse(Uint8Array.of(1, 0))).toThrow(
    "unknown or malformed command response",
  );
});

it("decodes the native connection status with a refused credential's reason", () => {
  const relay = loadRelay(null);
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(16, 1, 0, 1, 0))).toEqual({
    type: "nativeConnectionStatus",
    configured: true,
    explicitlyOffline: false,
    connected: true,
    authRejected: null,
  });
  const reason = Array.from("token expired", (char) => char.charCodeAt(0));
  expect(
    relay.decodeNativeForegroundResponse(Uint8Array.of(16, 1, 0, 0, 1, reason.length, ...reason)),
  ).toEqual({
    type: "nativeConnectionStatus",
    configured: true,
    explicitlyOffline: false,
    connected: false,
    authRejected: "token expired",
  });
  // A status from before the reason existed, or one cut short, fails closed.
  expect(() => relay.decodeNativeForegroundResponse(Uint8Array.of(16, 1, 0, 1))).toThrow(
    "unknown or malformed command response",
  );
  expect(() => relay.decodeNativeForegroundResponse(Uint8Array.of(16, 1, 0, 0, 0, 7))).toThrow(
    "unknown or malformed command response",
  );
});

it("decodes tick events with the current credential refusal and upstream failure", () => {
  const relay = loadRelay(null);
  // The bytes the Rust relay pins in tick_events_command_and_response_have_pinned_bytes.
  expect(
    relay.decodeNativeForegroundResponse(
      Uint8Array.of(26, 2, 91, 93, 1, 0xac, 0x02, 2, 110, 111, 1, 2, 3, 116, 108, 115, 1, 0),
    ),
  ).toEqual({
    type: "tickEvents",
    eventsJson: "[]",
    authRejection: { sequence: 300, reason: "no" },
    upstreamFailure: { sequence: 2, reason: "tls", retrying: true, code: null },
  });
  // ABI 6: a refusal ends with its error code (pinned beside the bytes above).
  const authorityChanged = Array.from("authority_changed", (char) => char.charCodeAt(0));
  expect(
    relay.decodeNativeForegroundResponse(
      Uint8Array.of(26, 2, 91, 93, 0, 1, 3, 2, 110, 111, 0, 1, 17, ...authorityChanged),
    ),
  ).toEqual({
    type: "tickEvents",
    eventsJson: "[]",
    authRejection: null,
    upstreamFailure: { sequence: 3, reason: "no", retrying: false, code: "authority_changed" },
  });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(26, 2, 91, 93, 0, 0))).toEqual({
    type: "tickEvents",
    eventsJson: "[]",
    authRejection: null,
    upstreamFailure: null,
  });
  expect(
    relay.decodeNativeForegroundResponse(Uint8Array.of(26, 2, 91, 93, 0, 1, 7, 1, 120, 0, 0)),
  ).toEqual({
    type: "tickEvents",
    eventsJson: "[]",
    authRejection: null,
    upstreamFailure: { sequence: 7, reason: "x", retrying: false, code: null },
  });
  for (const malformed of [
    Uint8Array.of(26, 2, 91, 93),
    Uint8Array.of(26, 2, 91, 93, 0),
    Uint8Array.of(26, 2, 91, 93, 0, 0, 0),
    Uint8Array.of(26, 2, 91, 93, 2, 0),
    Uint8Array.of(26, 2, 91, 93, 0, 1, 7, 1, 120),
    Uint8Array.of(26, 2, 91, 93, 0, 1, 7, 1, 120, 2),
    Uint8Array.of(26, 2, 91, 93, 1, 7, 2, 110, 111),
    // ABI 6: an upstream failure without its code option, or a bad one.
    Uint8Array.of(26, 2, 91, 93, 0, 1, 7, 1, 120, 0),
    Uint8Array.of(26, 2, 91, 93, 0, 1, 7, 1, 120, 0, 2),
    Uint8Array.of(26, 2, 91, 93, 0, 1, 7, 1, 120, 0, 1, 3, 120),
  ])
    expect(() => relay.decodeNativeForegroundResponse(malformed)).toThrow();
});

it("encodes the store delete and decodes its answer with the native relay's pinned bytes", () => {
  const relay = loadRelay(null);
  // Pinned beside delete_store_command_and_response_have_pinned_bytes.
  expect(relay.encodeNativeForegroundCommand({ type: "deleteStore" })).toEqual(Uint8Array.of(40));
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(31, 0xac, 0x02))).toEqual({
    type: "storeDeleted",
    pendingUploads: 300,
  });
});

it("encodes the pending upload rows command and decodes its answer with the native relay's pinned bytes", () => {
  const relay = loadRelay(null);
  // Pinned beside pending_upload_rows_has_pinned_bytes_and_names_the_foregrounds_row.
  expect(relay.encodeNativeForegroundCommand({ type: "pendingUploadRows", table: "t" })).toEqual(
    Uint8Array.of(41, 1, "t".charCodeAt(0)),
  );
  const id = new Uint8Array(16).fill(0xab);
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(32, 1, ...id))).toEqual({
    type: "pendingUploadRows",
    rows: [id],
  });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(32, 0))).toEqual({
    type: "pendingUploadRows",
    rows: [],
  });
  // A count that disagrees with the bytes after it is malformed.
  expect(() => relay.decodeNativeForegroundResponse(Uint8Array.of(32, 2, ...id))).toThrow(
    /malformed pending upload rows/,
  );
});

it("decodes a core operation error with its stable code and reason name beside the unchanged reason", () => {
  const relay = loadRelay(null);
  const ascii = (text: string) => Array.from(text, (char) => char.charCodeAt(0));
  const code = ascii("not_observed");
  const reasonName = ascii("missing_chunks");
  const reason = ascii("NotObserved: oops");

  // Without a reason name: the option tag is 0.
  expect(
    relay.decodeNativeForegroundResponse(
      Uint8Array.of(25, code.length, ...code, 0, reason.length, ...reason),
    ),
  ).toEqual({ type: "operationError", code: "not_observed", reason: "NotObserved: oops" });
  // With one (ABI 3): tag 1, then the name.
  expect(
    relay.decodeNativeForegroundResponse(
      Uint8Array.of(
        25,
        code.length,
        ...code,
        1,
        reasonName.length,
        ...reasonName,
        reason.length,
        ...reason,
      ),
    ),
  ).toEqual({
    type: "operationError",
    code: "not_observed",
    reasonName: "missing_chunks",
    reason: "NotObserved: oops",
  });
  // An uncoded failure keeps response 8 and has no code.
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(8, 4, 111, 111, 112, 115))).toEqual({
    type: "operationError",
    reason: "oops",
  });
  for (const malformed of [
    Uint8Array.of(25),
    Uint8Array.of(25, 3, 110, 111),
    Uint8Array.of(25, 1, 110),
    Uint8Array.of(25, 1, 110, 4, 111, 111, 112),
    Uint8Array.of(25, 1, 110, 1, 111, 0),
  ]) {
    expect(() => relay.decodeNativeForegroundResponse(malformed)).toThrow(/malformed/i);
  }
});

it("decodes canonical foreground handles through the JavaScript safe integer limit", () => {
  const relay = loadRelay(null);
  const corpus = [
    [0, [0]],
    [127, [127]],
    [128, [128, 1]],
    [16384, [128, 128, 1]],
    [Number.MAX_SAFE_INTEGER, [255, 255, 255, 255, 255, 255, 255, 15]],
  ] as const;
  for (const [value, bytes] of corpus) {
    expect(relay.decodeNativeForegroundResponse(Uint8Array.from([3, ...bytes]))).toEqual({
      type: "subscribed",
      subscription: value,
    });
    expect(relay.decodeNativeForegroundResponse(Uint8Array.from([7, ...bytes]))).toEqual({
      type: "pending",
      operation: value,
    });
    expect(relay.decodeNativeForegroundResponse(Uint8Array.from([10, ...bytes]))).toEqual({
      type: "transactionOpened",
      transaction: value,
    });
  }
});

it("rejects trailing, nonminimal, truncated, and out-of-range foreground handles", () => {
  const relay = loadRelay(null);
  const corpus = [
    [],
    [10, 0],
    [0, 0],
    [128, 0],
    [129, 0],
    [255, 0],
    [128],
    [128, 128, 128, 128, 128, 128, 128, 16], // 2^53 exceeds JS safe integers.
    [255, 255, 255, 255, 255, 255, 255, 255, 255, 1], // u64::MAX cannot be represented safely.
    [128, 128, 128, 128, 128, 128, 128, 128, 128, 2], // u64 overflow.
    [128, 128, 128, 128, 128, 128, 128, 128, 128, 128, 0],
  ];
  for (const bytes of corpus) {
    for (const tag of [3, 7, 10]) {
      expect(() => relay.decodeNativeForegroundResponse(Uint8Array.from([tag, ...bytes]))).toThrow(
        /malformed/,
      );
    }
  }
});

it("decodes terminal-operation JSON exactly on the ASCII fast path and strictly otherwise", () => {
  const relay = loadRelay(null);
  // The RN TS lib does not declare TextEncoder; encode UTF-8 by hand.
  const utf8 = (text: string) =>
    Uint8Array.from(
      unescape(encodeURIComponent(text))
        .split("")
        .map((char) => char.charCodeAt(0)),
    );
  const varint = (value: number) => {
    const out: number[] = [];
    do {
      let byte = value & 0x7f;
      value >>>= 7;
      if (value > 0) byte |= 0x80;
      out.push(byte);
    } while (value > 0);
    return out;
  };
  const deltaEvent = (json: Uint8Array) => {
    const tier = utf8("Local");
    return Uint8Array.from([
      4, // subscription events
      1, // one event
      3, // delta with terminal operations
      0,
      1,
      ...varint(tier.length),
      ...tier,
      ...varint(2),
      9,
      8,
      ...varint(json.length),
      ...json,
    ]);
  };
  const payload = Array.from({ length: 20_000 }, (_, index) => (index * 37) & 0xff);
  const operations = [
    {
      root_key: [1, 2, 3],
      path: [{ Collection: "comments" }, { Key: [4, 5] }],
      edit: { Insert: { index: 0, key: [6, 7], value: payload } },
    },
  ];
  // Larger than one fast-path chunk, so chunk boundaries are covered.
  const ascii = utf8(JSON.stringify(operations));
  expect(ascii.length).toBeGreaterThan(8192 * 4);
  const nonAscii = utf8(
    JSON.stringify([{ ...operations[0], path: [{ Collection: "kommentäre 💬" }] }]),
  );
  for (const [json, expected] of [
    [ascii, operations],
    [nonAscii, [{ ...operations[0], path: [{ Collection: "kommentäre 💬" }] }]],
  ] as const) {
    expect(relay.decodeNativeForegroundResponse(deltaEvent(json))).toEqual({
      type: "subscriptionEvents",
      events: [
        {
          type: "delta",
          reset: false,
          settled: true,
          tier: "Local",
          delta: Uint8Array.of(9, 8),
          terminalOperations: expected,
        },
      ],
    });
  }
  const malformed = Uint8Array.from([...utf8('["'), 0xc3, 0x28, 34, 93]);
  expect(() => relay.decodeNativeForegroundResponse(deltaEvent(malformed))).toThrow(
    /malformed UTF-8 terminal operations/,
  );
});

it("decodes a read's rows with the rows it left out, from the native relay's pinned bytes", () => {
  const relay = loadRelay(null);
  // Pinned by reported_rows_answer_has_pinned_bytes in jazz-native-relay.
  const json = '[{"table":"t","id":"i","column":null,"code":"key-pending"}]';
  const ascii = (text: string) => Array.from(text, (char) => char.charCodeAt(0));
  const answer = (unreadable: number[]) =>
    Uint8Array.from([38, 2, 9, 8, unreadable.length, ...unreadable]);
  expect(relay.decodeNativeForegroundResponse(answer(ascii(json)))).toEqual({
    type: "rows",
    rows: Uint8Array.of(9, 8),
    unreadable: json,
  });
  // A read that left none out is the unchanged `Rows` answer.
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(2, 2, 9, 8))).toEqual({
    type: "rows",
    rows: Uint8Array.of(9, 8),
  });
  for (const malformed of ['{"table":"t"}', "[", ""]) {
    expect(() => relay.decodeNativeForegroundResponse(answer(ascii(malformed)))).toThrow(
      /malformed unreadable rows/,
    );
  }
  const whole = answer(ascii(json));
  expect(() => relay.decodeNativeForegroundResponse(whole.subarray(0, whole.length - 1))).toThrow();
  expect(() => relay.decodeNativeForegroundResponse(Uint8Array.of(38, 5, 9, 8))).toThrow();
});

it("decodes a delta that names its unreadable rows with the native relay's pinned bytes", () => {
  const relay = loadRelay(null);
  // Pinned by unreadable_delta_event_has_pinned_bytes in jazz-native-relay.
  const json = '[{"table":"t","id":"i","column":null,"code":"key-pending"}]';
  const ascii = (text: string) => Array.from(text, (char) => char.charCodeAt(0));
  const event = (unreadable: number[]) =>
    Uint8Array.from([
      4, // subscription events
      1, // one event
      4, // delta with unreadable rows
      1,
      0,
      5,
      ...ascii("Local"),
      2,
      9,
      8,
      unreadable.length,
      ...unreadable,
    ]);
  expect(relay.decodeNativeForegroundResponse(event(ascii(json)))).toEqual({
    type: "subscriptionEvents",
    events: [
      {
        type: "delta",
        reset: true,
        settled: false,
        tier: "Local",
        delta: Uint8Array.of(9, 8),
        unreadable: json,
      },
    ],
  });
  for (const malformed of ['{"table":"t"}', "[", ""]) {
    expect(() => relay.decodeNativeForegroundResponse(event(ascii(malformed)))).toThrow(
      /malformed unreadable rows/,
    );
  }
  // Truncated: the list is cut short.
  expect(() => relay.decodeNativeForegroundResponse(event(ascii(json)).subarray(0, 20))).toThrow(
    /truncated/,
  );
});

it("encodes and decodes the slow-query log commands with the native relay's pinned bytes", () => {
  const relay = loadRelay(null);
  const ascii = (text: string) => Array.from(text, (char) => char.charCodeAt(0));
  expect(Array.from(relay.encodeNativeForegroundCommand({ type: "takeSlowQueryReport" }))).toEqual([
    36, 0,
  ]);
  expect(
    Array.from(relay.encodeNativeForegroundCommand({ type: "takeSlowQueryReport", app: "a" })),
  ).toEqual([36, 1, 1, ...ascii("a")]);
  expect(
    Array.from(relay.encodeNativeForegroundCommand({ type: "setSlowQueryThresholdMs", ms: 200 })),
  ).toEqual([37, 200, 1]);

  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(27, 2, ...ascii("[]")))).toEqual({
    type: "slowQueryReport",
    lines: [],
  });
  const json = JSON.stringify(["slow query in app a on todos: 1 slow run(s)"]);
  expect(
    relay.decodeNativeForegroundResponse(Uint8Array.of(27, json.length, ...ascii(json))),
  ).toEqual({ type: "slowQueryReport", lines: ["slow query in app a on todos: 1 slow run(s)"] });
  expect(relay.decodeNativeForegroundResponse(Uint8Array.of(28))).toEqual({
    type: "slowQueryThresholdSet",
  });
  // A report that isn't a JSON array of strings fails closed.
  expect(() =>
    relay.decodeNativeForegroundResponse(Uint8Array.of(27, 4, ...ascii("[1 ]"))),
  ).toThrow();
});

it("loads the host-neutral foreground host without React Native", () => {
  jest.resetModules();
  jest.doMock("react-native", () => {
    throw new Error("foreground-host must not import react-native");
  });
  jest.doMock("../NativeJazzRelay", () => {
    throw new Error("foreground-host must not import the TurboModule");
  });
  try {
    const host = require("../foreground-host") as typeof import("../foreground-host");
    expect(() =>
      host.installForegroundRuntimeFactory(null, "NitroUI relay is unavailable"),
    ).toThrow("NitroUI relay is unavailable");
    expect(() =>
      host.installForegroundRuntimeFactory(
        { getAbiVersion: () => NATIVE_RELAY_ABI_V1 + 1 },
        "unused",
      ),
    ).toThrow(`Jazz native relay ABI ${NATIVE_RELAY_ABI_V1 + 1} is incompatible`);
  } finally {
    jest.dontMock("react-native");
    jest.dontMock("../NativeJazzRelay");
  }
});
