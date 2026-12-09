import { Android, iOS, type HybridObject } from "nitro-core";

export * from "#nitro/JazzRelay";

/**
 * Jazz's native relay, embedded in the app's native build.
 *
 * Besides the typed members below, the C++ implementation adds one raw JSI
 * method, `install(platform)`, that installs the shared foreground HostObject
 * into the calling runtime (see `src/index.ts`).
 */
@iOS({
  language: "c++",
  implementation: {
    className: "HybridJazzRelay",
    include: "<JazzNitroUI/HybridJazzRelay.hpp>",
  },
})
@Android({
  language: "c++",
  implementation: {
    className: "HybridJazzRelay",
    include: "<JazzNitroUI/HybridJazzRelay.hpp>",
  },
})
export declare class JazzRelay extends HybridObject {
  public constructor();

  /** The embedded relay's ABI version; 0 when no relay artifact is linked. */
  readonly abiVersion: number;
}
