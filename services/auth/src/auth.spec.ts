import { test } from "node:test";
import assert from "node:assert/strict";
import { AuthService, normalizeScope } from "./auth.service";
import { sha256 } from "@nodepay/shared";
test("normalizes scopes and rejects unknown privileges", () => {
  assert.equal(
    normalizeScope("PAYMENTS:READ, payments:read ledger:read"),
    "ledger:read payments:read",
  );
  assert.equal(normalizeScope(""), "full");
  assert.throws(() => normalizeScope("superuser"));
});
test("revoked keys cannot authenticate even when cache invalidation failed", async () => {
  let cacheRead = false;
  const auth = new AuthService(
    { query: async () => ({ rowCount: 1, rows: [{}] }) } as any,
    {
      get: async () => {
        cacheRead = true;
        return '{"merchant_id":"m"}';
      },
    } as any,
  );
  await assert.rejects(
    auth.validate({ api_key: "revoked" }),
    (e: any) => e.getStatus() === 403,
  );
  assert.equal(cacheRead, false);
});
test("creates merchant and hashed key in one transaction, returning raw key only to caller", async () => {
  const calls: any[] = [];
  const auth = new AuthService(
    {
      transaction: async (fn: any) =>
        fn({
          query: async (...args: any[]) => {
            calls.push(args);
          },
        }),
    } as any,
    {} as any,
  );
  const result = await auth.create({
    merchant_name: "Test",
    merchant_email: "test@example.com",
  });
  assert.match(result.api_key, /^pk_live_/);
  assert.equal(calls.length, 2);
  assert.equal(calls[1][1][2], sha256(result.api_key));
  assert.ok(!calls.flat(2).includes(result.api_key));
});

test(
  "last-used tracking does not delay key validation",
  { timeout: 1000 },
  async () => {
    let finishTracking!: () => void;
    const tracking = new Promise<void>((resolve) => {
      finishTracking = resolve;
    });
    const db = {
      query: async (sql: string) => {
        if (sql.startsWith("UPDATE")) return tracking;
        if (sql.includes("revoked_keys")) return { rowCount: 0, rows: [] };
        return {
          rows: [
            {
              id: "key",
              merchant_id: "merchant",
              scope: "full",
              expires_at: new Date(Date.now() + 60000),
            },
          ],
        };
      },
    };
    const auth = new AuthService(
      db as any,
      { get: async () => null, set: async () => {} } as any,
    );
    try {
      assert.equal((await auth.validate({ api_key: "key" })).Valid, true);
    } finally {
      finishTracking();
    }
  },
);
