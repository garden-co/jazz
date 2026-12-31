#!/usr/bin/env node
// Points sccache at the compile cache on Cloudflare R2.
//
// The job has signed in to AWS as the cache's writer or reader. That role may
// call one function, which returns R2 credentials for this cache that expire
// within the hour. This script exports them, with the cache's address, to the
// job's later steps, in place of the AWS ones.
//
// Never fails the job: without credentials it exports SHARED_COMPILE_CACHE=off,
// drops the AWS ones, and the job compiles without the shared cache. It tries
// once and never falls back to other access.
import { createHash, createHmac } from "node:crypto";
import fs from "node:fs";
import { fileURLToPath } from "node:url";

const sha256 = (value) => createHash("sha256").update(value).digest("hex");
const hmac = (key, value) => createHmac("sha256", key).update(value).digest();

/** The headers of a signed `Invoke` of the function (AWS Signature Version 4). */
export function signedHeaders({ url, body, region, credentials, now }) {
  const time = new Date(now).toISOString().replace(/[-:]|\.\d{3}/g, "");
  const day = time.slice(0, 8);
  const headers = {
    host: url.host,
    "x-amz-date": time,
    "x-amz-security-token": credentials.sessionToken,
  };
  const names = Object.keys(headers).sort();
  const request = [
    "POST",
    url.pathname,
    "",
    ...names.map((name) => `${name}:${headers[name]}`),
    "",
    names.join(";"),
    sha256(body),
  ].join("\n");
  const scope = `${day}/${region}/lambda/aws4_request`;
  const key = [day, region, "lambda", "aws4_request"].reduce(
    hmac,
    `AWS4${credentials.secretAccessKey}`,
  );
  const signature = hmac(key, `AWS4-HMAC-SHA256\n${time}\n${scope}\n${sha256(request)}`).toString(
    "hex",
  );
  const { host: _, ...sent } = headers;
  return {
    ...sent,
    authorization: `AWS4-HMAC-SHA256 Credential=${credentials.accessKeyId}/${scope}, SignedHeaders=${names.join(";")}, Signature=${signature}`,
  };
}

const shapes = {
  accessKeyId: /^[0-9a-f]+$/,
  secretAccessKey: /^[0-9a-f]{64}$/,
  sessionToken: /^[A-Za-z0-9+/=]+$/,
  endpoint: /^https:\/\/[0-9a-f]+\.r2\.cloudflarestorage\.com$/,
  bucket: /^[a-z0-9-]+$/,
  prefix: /^[A-Za-z0-9/_.-]+$/,
};

async function fetchCredentials({ env, fetch, now }) {
  const credentials = {
    accessKeyId: env.AWS_ACCESS_KEY_ID,
    secretAccessKey: env.AWS_SECRET_ACCESS_KEY,
    sessionToken: env.AWS_SESSION_TOKEN,
  };
  if (Object.values(credentials).some((value) => !value)) throw new Error("not signed in to AWS");
  const url = new URL(
    `https://lambda.${env.CACHE_REGION}.amazonaws.com/2015-03-31/functions/${env.CACHE_FUNCTION}/invocations`,
  );
  const response = await fetch(url, {
    method: "POST",
    headers: signedHeaders({ url, body: "", region: env.CACHE_REGION, credentials, now }),
    signal: AbortSignal.timeout(15_000),
  });
  // The answer's text may hold credentials: errors name only its status.
  if (!response.ok || response.headers.get("x-amz-function-error"))
    throw new Error(`${env.CACHE_FUNCTION} failed (HTTP ${response.status})`);
  const answer = await response.json().catch(() => ({}));
  for (const [field, shape] of Object.entries(shapes))
    if (typeof answer[field] !== "string" || !shape.test(answer[field]))
      throw new Error(`${env.CACHE_FUNCTION} returned no valid ${field}`);
  return answer;
}

export async function run({
  env = process.env,
  fetch = globalThis.fetch,
  now = Date.now(),
  log = console.log,
} = {}) {
  let exported;
  try {
    const answer = await fetchCredentials({ env, fetch, now });
    for (const secret of [answer.secretAccessKey, answer.sessionToken])
      log(`::add-mask::${secret}`);
    exported = {
      AWS_ACCESS_KEY_ID: answer.accessKeyId,
      AWS_SECRET_ACCESS_KEY: answer.secretAccessKey,
      AWS_SESSION_TOKEN: answer.sessionToken,
      SCCACHE_BUCKET: answer.bucket,
      SCCACHE_ENDPOINT: answer.endpoint,
      SCCACHE_REGION: "auto",
      SCCACHE_S3_USE_SSL: "true",
      SCCACHE_S3_KEY_PREFIX: `${answer.prefix}${env.CACHE_SUBFOLDER ? `/${env.CACHE_SUBFOLDER}` : ""}`,
    };
    log(`Compile cache: R2, through ${env.CACHE_FUNCTION}`);
  } catch (error) {
    exported = {
      SHARED_COMPILE_CACHE: "off",
      AWS_ACCESS_KEY_ID: "",
      AWS_SECRET_ACCESS_KEY: "",
      AWS_SESSION_TOKEN: "",
    };
    log(`::warning::Compiling without the shared compile cache: ${error.message}`);
  }
  fs.appendFileSync(
    env.GITHUB_ENV,
    Object.entries(exported)
      .map(([name, value]) => `${name}=${value}\n`)
      .join(""),
  );
  return exported.SHARED_COMPILE_CACHE !== "off";
}

if (process.argv[1] === fileURLToPath(import.meta.url)) await run();
