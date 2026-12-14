// Compact R2 BlobRef pointer format stored inline in `keystone_kv.value` for large values.
//
// Canonical JSON values ALWAYS begin with an ASCII byte >= 0x22 (`"`, `-`, `0`-`9`, `[`, `{`,
// `f`, `n`, `t`), so leading byte `0x00` unambiguously tags an offloaded R2 BlobRef envelope:
//   0x00 || UTF-8 JSON {"h":"<sha256Hex>","k":"<r2Key>","s":<byteSize>,"v":1}
//
// Storing `sha256` and `size` inside the ~135-byte pointer enables O(1) zero-R2-read
// content-equality CAS (`expected`) and zero-copy shard splits.

const TEXT_ENCODER = new TextEncoder();
const TEXT_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export const BLOB_REF_MAGIC = 0x00;
export const BLOB_REF_VERSION = 1;
export const DEFAULT_BLOB_THRESHOLD_BYTES = 64 * 1024;
export const DEFAULT_BLOB_RETIRE_GRACE_MS = 30_000;
export const DEFAULT_BLOB_PENDING_TTL_MS = 60_000;

export interface BlobRef {
  readonly key: string;
  readonly size: number;
  readonly sha256: string;
}

const SHA256_HEX_RE = /^[0-9a-f]{64}$/;

export function isBlobRefBytes(bytes: Uint8Array): boolean {
  return bytes.byteLength > 1 && bytes[0] === BLOB_REF_MAGIC;
}

export function encodeBlobRef(ref: BlobRef): Uint8Array {
  if (ref.key.length === 0) {
    throw new RangeError("BlobRef key must be non-empty");
  }
  if (!Number.isSafeInteger(ref.size) || ref.size < 0) {
    throw new RangeError(`BlobRef size must be a non-negative integer, got ${ref.size}`);
  }
  if (!SHA256_HEX_RE.test(ref.sha256)) {
    throw new RangeError(`BlobRef sha256 must be 64 lowercase hex chars`);
  }
  const payload = TEXT_ENCODER.encode(
    JSON.stringify({ h: ref.sha256, k: ref.key, s: ref.size, v: BLOB_REF_VERSION }),
  );
  const out = new Uint8Array(1 + payload.byteLength);
  out[0] = BLOB_REF_MAGIC;
  out.set(payload, 1);
  return out;
}

export function decodeBlobRef(bytes: Uint8Array): BlobRef {
  if (!isBlobRefBytes(bytes)) {
    throw new RangeError("Invalid BlobRef: missing 0x00 magic prefix");
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(TEXT_DECODER.decode(bytes.subarray(1)));
  } catch {
    throw new RangeError("Invalid BlobRef: corrupt JSON payload");
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new RangeError("Invalid BlobRef: expected JSON object");
  }
  const rec = parsed as Record<string, unknown>;
  const version = rec["v"];
  const key = rec["k"];
  const size = rec["s"];
  const sha256 = rec["h"];
  if (
    version !== BLOB_REF_VERSION ||
    typeof key !== "string" ||
    key.length === 0 ||
    typeof size !== "number" ||
    !Number.isSafeInteger(size) ||
    size < 0 ||
    typeof sha256 !== "string" ||
    !SHA256_HEX_RE.test(sha256)
  ) {
    throw new RangeError("Invalid BlobRef: malformed envelope fields");
  }
  return { key, size, sha256 };
}

const HEX_CHARS = "0123456789abcdef";

export async function sha256Hex(bytes: Uint8Array): Promise<string> {
  // Copy into a fresh ArrayBuffer-backed view so WebCrypto accepts SharedArrayBuffer-backed inputs cleanly.
  const copy = new Uint8Array(bytes.byteLength);
  copy.set(bytes);
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", copy));
  let hex = "";
  for (let i = 0; i < digest.byteLength; i += 1) {
    const b = digest[i]!;
    hex += HEX_CHARS[b >> 4]! + HEX_CHARS[b & 0x0f]!;
  }
  return hex;
}
