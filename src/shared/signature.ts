import { createHmac, timingSafeEqual } from "node:crypto";

/**
 * Signature scheme (Stripe-style):
 *   X-Signature: t=<unix seconds>,v1=<hex hmac>[,v1=<hex hmac>...]
 *   hmac = HMAC-SHA256(secret, "<t>.<raw body>")
 *
 * - The timestamp is part of the signed payload, so a captured request cannot be
 *   replayed outside the tolerance window by only changing the header.
 * - Several v1 entries / several secrets are accepted so secrets can be rotated
 *   without downtime.
 */
export const SIGNATURE_HEADER = "x-signature";
export const DEFAULT_TOLERANCE_SECONDS = 300;

export type VerifyFailure =
  | "missing_header"
  | "malformed_header"
  | "timestamp_out_of_tolerance"
  | "signature_mismatch";

export type VerifyResult = { ok: true } | { ok: false; reason: VerifyFailure };

export function sign(secret: string, timestampSeconds: number, rawBody: string): string {
  return createHmac("sha256", secret).update(`${timestampSeconds}.${rawBody}`).digest("hex");
}

export function buildSignatureHeader(secret: string, timestampSeconds: number, rawBody: string): string {
  return `t=${timestampSeconds},v1=${sign(secret, timestampSeconds, rawBody)}`;
}

interface ParsedHeader {
  timestamp: number;
  signatures: string[];
}

function parseHeader(header: string): ParsedHeader | undefined {
  let timestamp: number | undefined;
  const signatures: string[] = [];
  for (const part of header.split(",")) {
    const eq = part.indexOf("=");
    if (eq < 0) return undefined;
    const key = part.slice(0, eq).trim();
    const value = part.slice(eq + 1).trim();
    if (key === "t") {
      if (!/^\d{1,12}$/.test(value)) return undefined;
      timestamp = Number(value);
    } else if (key === "v1") {
      if (!/^[0-9a-f]{64}$/i.test(value)) return undefined;
      signatures.push(value.toLowerCase());
    }
    // Unknown keys (future scheme versions) are ignored on purpose.
  }
  if (timestamp === undefined || signatures.length === 0) return undefined;
  return { timestamp, signatures };
}

function safeEqualHex(a: string, b: string): boolean {
  const ba = Buffer.from(a, "hex");
  const bb = Buffer.from(b, "hex");
  // Lengths are validated (64 hex chars) before this point, but guard anyway:
  // timingSafeEqual throws on length mismatch.
  return ba.length === bb.length && timingSafeEqual(ba, bb);
}

export function verifySignature(params: {
  header: string | undefined;
  rawBody: string;
  secrets: readonly string[];
  /** Current time, unix seconds. Injected for deterministic tests. */
  nowSeconds: number;
  toleranceSeconds?: number;
}): VerifyResult {
  const { header, rawBody, secrets, nowSeconds, toleranceSeconds = DEFAULT_TOLERANCE_SECONDS } = params;
  if (!header) return { ok: false, reason: "missing_header" };

  const parsed = parseHeader(header);
  if (!parsed) return { ok: false, reason: "malformed_header" };

  // Cheap check first; also rejects far-future timestamps.
  if (Math.abs(nowSeconds - parsed.timestamp) > toleranceSeconds) {
    return { ok: false, reason: "timestamp_out_of_tolerance" };
  }

  // No early exit between candidates: the loop does the same work whether or not
  // the first secret matches.
  let match = false;
  for (const secret of secrets) {
    const expected = sign(secret, parsed.timestamp, rawBody);
    for (const candidate of parsed.signatures) {
      if (safeEqualHex(expected, candidate)) match = true;
    }
  }
  return match ? { ok: true } : { ok: false, reason: "signature_mismatch" };
}
