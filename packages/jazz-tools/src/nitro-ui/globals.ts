// Installs the web globals Jazz needs that NitroUI's Hermes lacks (see
// ./hermes-globals.ts). `jazz-nitro-ui/bundler` imports this first in the
// app's entry; without that plugin, import it as the entry's first line.
import { installHermesGlobals } from "./hermes-globals.js";

installHermesGlobals();
