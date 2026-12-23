import type { S3BlobStore, VercelBlobStore } from "../backend/blobs.js";

/** What a `vercel()` core is started with for `vercelBlob()`. */
export interface VercelBlob {
  useReadWriteToken?: boolean;
  storeId: string;
  prefix?: string;
}

/**
 * The Blob store connected to the project for OIDC: `BLOB_STORE_ID`. A
 * connection with only `BLOB_READ_WRITE_TOKEN` does not count: the core
 * authenticates with the function's OIDC token alone, and the token never
 * reaches it.
 */
export function connectedBlobStore(env: Record<string, string | undefined>): string | undefined {
  return env.BLOB_STORE_ID?.replace(/^store_/, "") || undefined;
}

/** Resolve `vercelBlob()` for a `vercel()` core from its options and the function's environment. */
export function resolveVercelBlob(
  blobs: VercelBlobStore,
  env: Record<string, string | undefined>,
): VercelBlob {
  const tokenStore = /^vercel_blob_rw_([^_]+)_/.exec(blobs.credentials?.readWriteToken ?? "")?.[1];
  const storeId = blobs.storeId?.replace(/^store_/, "") ?? tokenStore ?? connectedBlobStore(env);
  if (!storeId) {
    throw new Error(
      "vercel({ blobs: vercelBlob() }): BLOB_STORE_ID is not set. Connect a Blob store to this project (Storage tab in the Vercel dashboard), or pass vercelBlob({ storeId }).",
    );
  }
  if (!/^[a-zA-Z0-9-]+$/.test(storeId)) throw new Error("vercelBlob(): invalid storeId");
  return {
    storeId,
    ...(blobs.credentials && { useReadWriteToken: true }),
    ...(blobs.prefix === undefined ? {} : { prefix: blobs.prefix }),
  };
}

/** The AWS region a Vercel region runs in. */
function awsRegionOfVercel(region: string): string | undefined {
  return VERCEL_TO_AWS[region];
}

const VERCEL_TO_AWS: Record<string, string> = {
  iad1: "us-east-1",
  cle1: "us-east-2",
  sfo1: "us-west-1",
  pdx1: "us-west-2",
  yul1: "ca-central-1",
  gru1: "sa-east-1",
  dub1: "eu-west-1",
  lhr1: "eu-west-2",
  cdg1: "eu-west-3",
  fra1: "eu-central-1",
  arn1: "eu-north-1",
  cpt1: "af-south-1",
  dxb1: "me-central-1",
  bom1: "ap-south-1",
  sin1: "ap-southeast-1",
  syd1: "ap-southeast-2",
  hkg1: "ap-east-1",
  hnd1: "ap-northeast-1",
  icn1: "ap-northeast-2",
  kix1: "ap-northeast-3",
};

/** What a `vercel()` core is started with for `s3()`. */
export interface VercelS3 {
  bucket: string;
  region: string;
  roleArn?: string;
  endpoint?: string;
  prefix?: string;
}

/**
 * Resolve `s3()` for a `vercel()` core from its options and the function's
 * environment (the Marketplace's AWS integration), warning when the bucket
 * is in another region than the Sandbox.
 *
 * Vercel sets `AWS_REGION` to the function's own region unless the project
 * sets it, so without `s3({ region })` the region is only a first guess:
 * the core signs for the region the bucket answers it is in.
 */
export function resolveVercelS3(
  blobs: S3BlobStore,
  sandboxRegion: string,
  env: Record<string, string | undefined>,
  warn: (message: string) => void = console.warn,
): VercelS3 {
  const bucket = blobs.bucket ?? env.S3_BUCKET_NAME;
  const region = blobs.region ?? env.AWS_REGION ?? (blobs.endpoint ? "auto" : undefined);
  const roleArn = blobs.credentials ? undefined : env.AWS_ROLE_ARN;
  const missing = [
    bucket ? null : "S3_BUCKET_NAME (or s3({ bucket }))",
    region ? null : "AWS_REGION (or s3({ region }))",
    roleArn || blobs.credentials ? null : "AWS_ROLE_ARN",
  ].filter((name): name is string => name !== null);
  if (missing.length > 0) {
    throw new Error(
      `vercel({ blobs: s3() }): ${missing.join(", ")} not set. Connect an AWS S3 bucket to this project through the Vercel Marketplace, which sets them, or set them yourself.`,
    );
  }
  const aws = awsRegionOfVercel(sandboxRegion);
  if (!blobs.endpoint && aws && aws !== region) {
    warn(
      `vercel({ blobs: s3() }): the bucket ${bucket} is in ${region}, but the core runs in ${sandboxRegion} (${aws}). Every chunk crosses regions; put the bucket in ${aws}.`,
    );
  }
  return {
    bucket: bucket!,
    region: region!,
    ...(roleArn && { roleArn }),
    ...(blobs.endpoint === undefined ? {} : { endpoint: blobs.endpoint }),
    ...(blobs.prefix === undefined ? {} : { prefix: blobs.prefix }),
  };
}
