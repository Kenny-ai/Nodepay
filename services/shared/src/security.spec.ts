import { test } from "node:test";
import assert from "node:assert/strict";
import {
  internalAuth,
  sha256,
  hmac,
  json,
  integer,
  validateConfig,
} from "./index";
import type { Request, Response } from "express";
function authorize(body: string, mutate: Partial<Record<string, string>> = {}) {
  process.env.INTERNAL_AUTH_SECRET = "test-secret";
  const timestamp = String(Math.floor(Date.now() / 1000));
  const headers: Record<string, string> = {
    "x-internal-timestamp": timestamp,
    "x-internal-body-sha256": sha256(body),
    "x-request-id": "req",
    "x-merchant-id": "merchant",
  };
  headers["x-internal-signature"] = hmac(
    [
      "POST",
      "/payments/?page=1",
      timestamp,
      "req",
      "merchant",
      sha256(body),
    ].join("\n"),
    "test-secret",
  );
  Object.assign(headers, mutate);
  let error: any;
  internalAuth(
    {
      path: "/payments/",
      originalUrl: "/payments/?page=1",
      method: "POST",
      rawBody: Buffer.from(body),
      header: (key: string) => headers[key],
    } as any,
    {} as Response,
    (e) => {
      error = e;
    },
  );
  return error;
}
test("authenticates exact raw JSON bytes, including whitespace and query string", () => {
  assert.equal(authorize('{ "amount": 100 }'), undefined);
});
test("rejects changed body hashes, signatures and stale timestamps", () => {
  for (const headers of [
    { "x-internal-body-sha256": sha256("changed") },
    { "x-internal-signature": "forged" },
    { "x-internal-timestamp": "0" },
  ])
    assert.equal(authorize("{}", headers).getStatus(), 401);
});
test("int64 values survive request parsing and response serialization exactly", () => {
  const source = '{"amount":9223372036854775807}';
  const value = json.parse(source);
  assert.equal(integer(value.amount), 9223372036854775807n);
  assert.equal(json.stringify(value), source);
  assert.throws(() => integer(9007199254740992));
  assert.throws(() => integer(9223372036854775808n));
  assert.throws(() => integer(1.1));
});
test("rejects prototype pollution JSON", () => {
  assert.throws(() => json.parse('{"__proto__":{"admin":true}}'));
});
