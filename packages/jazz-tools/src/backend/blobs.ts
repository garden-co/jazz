// Where a core keeps the bytes of large values once they settle.
import type { S3BlobStore, VercelBlobStore } from "jazz-wasm/durable-object/blob-stores.js";
export type { S3BlobStore, VercelBlobStore } from "jazz-wasm/durable-object/blob-stores.js";

/**
 * Where a store keeps the bytes of large values once they settle. Rows and
 * the chunk index stay in the database either way.
 * - `files()`: one file per chunk in a directory.
 * - `s3()`: one object per chunk in an S3-compatible bucket.
 * - `vercelBlob()`: one private blob per chunk in a Vercel Blob store.
 * - `"sqlite"`: inside the database file. Works, but the file grows with
 *   every large value, so it is not recommended.
 */
export type BlobStore =
  | { readonly kind: "files"; readonly dir?: string }
  | S3BlobStore
  | VercelBlobStore
  | "sqlite";

export function validateBlobCredentials(blobs: BlobStore): void {
  if (blobs === "sqlite" || blobs.kind === "files" || blobs.credentials === undefined) return;
  if (blobs.kind === "vercel-blob") {
    requireCredential("readWriteToken", blobs.credentials?.readWriteToken);
    return;
  }
  requireCredential("accessKeyId", blobs.credentials?.accessKeyId);
  requireCredential("secretAccessKey", blobs.credentials?.secretAccessKey);
  if (blobs.credentials.sessionToken !== undefined) {
    requireCredential("sessionToken", blobs.credentials.sessionToken);
  }
}

function requireCredential(field: string, value: unknown) {
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new Error(`blobs.credentials.${field} must be a nonempty string`);
  }
}

/**
 * Large-value bytes as files in `dir`, by default `blobs/` in the store's
 * directory. A store keeps the blob store it was first opened with; one that
 * started on `"sqlite"` may move to `files()` or `s3()` later.
 */
export function files(options: { dir?: string } = {}): Extract<BlobStore, { kind: "files" }> {
  return { kind: "files", ...(options.dir === undefined ? {} : { dir: options.dir }) };
}

/**
 * Large-value bytes in an S3-compatible bucket: AWS S3 (on Vercel, the
 * Marketplace's AWS integration sets `S3_BUCKET_NAME`, `AWS_REGION` and
 * `AWS_ROLE_ARN`, and the core assumes that role with the function's own
 * OIDC token), MinIO, or Cloudflare R2 through R2's S3 API (an `endpoint`
 * of `https://<account id>.r2.cloudflarestorage.com`, `region: "auto"` and an
 * R2 API token's keys). On a Durable Object, configure the core Worker with
 * this helper or use a direct R2 binding via `r2(bucket)`. Native SQLite finds
 * credentials as the AWS SDKs do: `AWS_ACCESS_KEY_ID` and
 * `AWS_SECRET_ACCESS_KEY`, then `AWS_ROLE_ARN` with
 * `AWS_WEB_IDENTITY_TOKEN_FILE`, then the role ECS, Fargate, EKS Pod
 * Identity or Lambda attaches to the container, then an EC2 instance
 * profile (IMDSv2). Every chunk is put with its SHA-256, so
 * the bucket itself rejects corrupted uploads.
 *
 * Each store keeps its objects under a prefix of its own (it deletes the
 * chunks it no longer needs), so one bucket serves many stores. A
 * `vercel()` core also claims the bucket for its Vercel environment, and a
 * core of another environment is refused there: give production and
 * previews a bucket each.
 */
export function s3(options: Omit<S3BlobStore, "kind"> = {}): S3BlobStore {
  const set = Object.entries(options).filter(([, value]) => value !== undefined);
  return { kind: "s3", ...Object.fromEntries(set) };
}

/**
 * Large-value bytes in a private Vercel Blob store. With `sqlite()` or `vercel()`, supply
 * `credentials: { readWriteToken }` (native SQLite also reads `BLOB_READ_WRITE_TOKEN`).
 * On Vercel, omitting credentials uses the connected store and authenticates
 * with the function's workload OIDC token. Browsers send and fetch large values
 * through the app's `/jazz` route. The core reads and writes the blobs.
 * Blobs are private, and each is checked against its SHA-256 when read.
 *
 * One Blob store serves one Vercel environment: any function of the
 * environment's OIDC token reaches the whole store, so the first core
 * claims it for its environment, and a core of another environment is
 * refused. Connect a separate Blob store to production and to previews.
 */
export function vercelBlob(options: Omit<VercelBlobStore, "kind"> = {}): VercelBlobStore {
  const set = Object.entries(options).filter(([, value]) => value !== undefined);
  return { kind: "vercel-blob", ...Object.fromEntries(set) };
}
