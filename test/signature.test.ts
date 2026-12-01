import { describe, expect, it } from "vitest";
import { buildSignatureHeader, sign, verifySignature } from "../src/shared/signature";

const SECRET = "whsec_test_secret";
const NOW = 1_800_000_000;
const BODY = JSON.stringify({ id: "evt_1" });

const verify = (header: string | undefined, overrides: Partial<Parameters<typeof verifySignature>[0]> = {}) =>
  verifySignature({ header, rawBody: BODY, secrets: [SECRET], nowSeconds: NOW, ...overrides });

describe("verifySignature", () => {
  it("accepts a correctly signed, fresh request", () => {
    expect(verify(buildSignatureHeader(SECRET, NOW, BODY))).toEqual({ ok: true });
  });

  it("rejects a missing header", () => {
    expect(verify(undefined)).toEqual({ ok: false, reason: "missing_header" });
  });

  it.each([
    ["garbage", "not-a-signature"],
    ["no timestamp", `v1=${"a".repeat(64)}`],
    ["no v1", `t=${NOW}`],
    ["non-hex v1", `t=${NOW},v1=${"z".repeat(64)}`],
    ["short v1", `t=${NOW},v1=abcd`],
    ["non-numeric t", `t=yesterday,v1=${"a".repeat(64)}`],
  ])("rejects a malformed header (%s)", (_name, header) => {
    expect(verify(header)).toEqual({ ok: false, reason: "malformed_header" });
  });

  it("rejects a tampered body", () => {
    const header = buildSignatureHeader(SECRET, NOW, BODY);
    expect(verify(header, { rawBody: BODY.replace("evt_1", "evt_2") })).toEqual({
      ok: false,
      reason: "signature_mismatch",
    });
  });

  it("rejects a signature made with another secret", () => {
    expect(verify(buildSignatureHeader("other", NOW, BODY))).toEqual({ ok: false, reason: "signature_mismatch" });
  });

  it("does not let an attacker refresh an old signature by rewriting t", () => {
    const old = NOW - 3600;
    const sig = sign(SECRET, old, BODY);
    // Valid signature for t=old, but header claims t=NOW: the HMAC covers the timestamp.
    expect(verify(`t=${NOW},v1=${sig}`)).toEqual({ ok: false, reason: "signature_mismatch" });
  });

  describe("timestamp tolerance", () => {
    it("accepts exactly at the tolerance boundary", () => {
      expect(verify(buildSignatureHeader(SECRET, NOW - 300, BODY), { toleranceSeconds: 300 })).toEqual({ ok: true });
    });
    it("rejects a replay older than the tolerance", () => {
      expect(verify(buildSignatureHeader(SECRET, NOW - 301, BODY), { toleranceSeconds: 300 })).toEqual({
        ok: false,
        reason: "timestamp_out_of_tolerance",
      });
    });
    it("rejects timestamps too far in the future", () => {
      expect(verify(buildSignatureHeader(SECRET, NOW + 301, BODY), { toleranceSeconds: 300 })).toEqual({
        ok: false,
        reason: "timestamp_out_of_tolerance",
      });
    });
    it("defaults to 5 minutes", () => {
      expect(verify(buildSignatureHeader(SECRET, NOW - 299, BODY))).toEqual({ ok: true });
      expect(verify(buildSignatureHeader(SECRET, NOW - 301, BODY)).ok).toBe(false);
    });
  });

  describe("secret rotation", () => {
    it("accepts a signature from either the old or the new secret", () => {
      const secrets = ["new-secret", "old-secret"];
      expect(verify(buildSignatureHeader("old-secret", NOW, BODY), { secrets })).toEqual({ ok: true });
      expect(verify(buildSignatureHeader("new-secret", NOW, BODY), { secrets })).toEqual({ ok: true });
    });
    it("accepts a header carrying several v1 signatures if one matches", () => {
      const header = `t=${NOW},v1=${sign("old", NOW, BODY)},v1=${sign(SECRET, NOW, BODY)}`;
      expect(verify(header)).toEqual({ ok: true });
    });
    it("rejects once the old secret has been removed", () => {
      expect(verify(buildSignatureHeader("old-secret", NOW, BODY), { secrets: ["new-secret"] }).ok).toBe(false);
    });
  });

  it("accepts upper-case hex and ignores unknown header keys", () => {
    const sig = sign(SECRET, NOW, BODY).toUpperCase();
    expect(verify(`t=${NOW}, v0=legacy, v1=${sig}`)).toEqual({ ok: true });
  });
});
