#!/usr/bin/env node
/**
 * Waits until npm's registry serves every package a release published, so that
 * the GitHub release never announces a version people can't install. npm
 * accepts an upload first and lists it later: jazz-tools 2.0.0-beta.12 took
 * eight minutes, and the release went public before it.
 *
 * The React Native packages (NOT_AWAITED) don't hold it up: npm can take much
 * longer to list them, and nothing else needs them to install. It only warns.
 *
 * It only reads, so running it again continues the wait and publishes nothing.
 *
 * Usage: PACKAGES='[{"spec": "<name>@<version>", "integrity": "sha512-…"}]' await-npm.mjs <minutes>
 */
import { pathToFileURL } from "node:url";

/** jazz-tools names jazz-rn only as an optional peer, so it installs without these. */
export const NOT_AWAITED = new Set(["jazz-rn", "jazz-rn-android", "jazz-rn-ios"]);
const awaited = ({ spec }) => !NOT_AWAITED.has(spec.slice(0, spec.lastIndexOf("@")));

/** The packages in npm-publish.mjs's output; throws unless every entry is complete and valid. */
export function readPackages(json) {
  let packages;
  try {
    packages = JSON.parse(json ?? "");
  } catch {
    throw new Error("PACKAGES isn't JSON");
  }
  if (!Array.isArray(packages) || packages.length === 0) throw new Error("PACKAGES lists nothing");
  for (const { spec, integrity } of packages.map((entry) => entry ?? {})) {
    if (!/^(@[a-z0-9][\w.-]*\/)?[a-z0-9][\w.-]*@\d+\.\d+\.\d+(-[\w.-]+)?$/.test(spec))
      throw new Error(`PACKAGES has an invalid name@version: ${JSON.stringify(spec)}`);
    if (!/^sha512-[A-Za-z0-9+/]{86}==$/.test(integrity))
      throw new Error(`PACKAGES has no valid SHA-512 for ${spec}`);
  }
  return packages;
}

/** npm serves other content under this version: waiting can't fix it. */
class WrongFile extends Error {}

/**
 * Why a package can't be installed yet, or undefined if it can. Asks what
 * `npm install` asks. Throws WrongFile if npm lists another file.
 */
export async function whyNotServed({ spec, integrity }, request = fetch) {
  const at = spec.lastIndexOf("@");
  const [name, version] = [spec.slice(0, at), spec.slice(at + 1)];
  // Per request, so one stuck connection can't use up the wait.
  const signal = () => AbortSignal.timeout(30_000);
  try {
    const response = await request(`https://registry.npmjs.org/${name.replace("/", "%2f")}`, {
      headers: { accept: "application/vnd.npm.install-v1+json" },
      signal: signal(),
    });
    if (!response.ok) return `HTTP ${response.status}`;
    const dist = (await response.json()).versions?.[version]?.dist;
    if (!dist?.tarball) return "version not listed";
    if (dist.integrity !== integrity)
      throw new WrongFile(
        `npm serves another file as ${spec}: ${dist.integrity}, but this release built ${integrity}`,
      );
    const file = await request(dist.tarball, { method: "HEAD", signal: signal() });
    return file.ok ? undefined : `its file answers HTTP ${file.status}`;
  } catch (error) {
    if (error instanceof WrongFile) throw error;
    return String(error?.message ?? error);
  }
}

/**
 * Resolves once every awaited package is served, with the NOT_AWAITED ones that
 * aren't yet; at the deadline, throws naming the awaited ones that aren't.
 */
export async function awaitServed(
  packages,
  { deadline, everyMs = 15_000, log = console.log, request = fetch },
) {
  let missing = packages;
  for (;;) {
    const answers = await Promise.all(
      missing.map(async (item) => ({ item, why: await whyNotServed(item, request) })),
    );
    for (const { item, why } of answers) if (!why) log(`${item.spec} is on npm`);
    const unserved = answers.filter(({ why }) => why);
    const left = unserved.filter(({ item }) => awaited(item));
    if (left.length === 0) return unserved.map(({ item }) => item.spec);
    const list = left.map(({ item, why }) => `${item.spec} (${why})`).join(", ");
    if (Date.now() + everyMs > deadline)
      throw new Error(
        `npm accepted these packages but still doesn't serve them: ${list}. ` +
          'Nothing needs publishing again. "Re-run failed jobs" continues the wait. ' +
          "If they stay missing, check whether they wait for a maintainer's approval on npmjs.com.",
      );
    log(`Waiting for ${list}`);
    missing = unserved.map(({ item }) => item);
    await new Promise((resolve) => setTimeout(resolve, everyMs));
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const minutes = Number(process.argv[2] ?? NaN);
  try {
    if (!(minutes >= 0)) throw new Error("usage: PACKAGES=<JSON> await-npm.mjs <minutes>");
    const packages = readPackages(process.env.PACKAGES);
    const late = await awaitServed(packages, { deadline: Date.now() + minutes * 60_000 });
    if (late.length > 0)
      console.log(
        `::warning::npm doesn't serve ${late.join(", ")} yet. The release goes on without waiting: React Native apps can install it once npm lists them.`,
      );
    console.log(`npm serves ${packages.length - late.length} of ${packages.length} packages`);
  } catch (error) {
    console.error(`::error::${error.message}`);
    process.exitCode = 1;
  }
}
