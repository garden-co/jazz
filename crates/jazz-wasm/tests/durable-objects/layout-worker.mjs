import { LargeValueBucket } from "../../durable-object/host.js";
import { blobStore } from "../../durable-object/blob-stores.js";
export default {
  async fetch(request, env) {
    const options = {
      r2: { kind: "r2", bucket: env.BUCKET },
      s3: {
        kind: "s3",
        bucket: "bucket",
        region: "auto",
        credentials: { accessKeyId: "key", secretAccessKey: "secret" },
      },
      "vercel-blob": {
        kind: "vercel-blob",
        credentials: { readWriteToken: "vercel_blob_rw_fixture_token" },
      },
    };
    const adapter = blobStore(options[env.KIND], env, () => "fixture-signature");
    const app = "fixture-app";
    const reading = request.method === "GET";
    const claimed = { get: () => (reading ? "jazz/fixture-app/" : null), set() {} };
    const bucket = new LargeValueBucket(
      adapter,
      LargeValueBucket.prefix(undefined, app),
      app,
      claimed,
    );
    const key = new URL(request.url).pathname.slice(1);
    if (reading) {
      const { fetched } = await bucket.run({ fetches: [key] });
      return new Response(fetched[0]);
    }
    const bytes = new Uint8Array(await request.arrayBuffer());
    const { put } = await bucket.run({ puts: [key] }, () => bytes);
    return new Response(put[0]);
  },
};
