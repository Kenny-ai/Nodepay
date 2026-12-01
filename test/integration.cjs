// Uses a disposable schema; never clears application tables.
const { test } = require("node:test");
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { Database, Metrics, ulid, json } = require("@nodepay/shared");
const { AuthService } = require("../services/auth/dist/auth.service");
const { PaymentService } = require("../services/payment/dist/payment.service");
const { LedgerService } = require("../services/ledger/dist/ledger.service");

test("PostgreSQL migration contracts and concurrency", async (t) => {
  assert.ok(
    process.env.TEST_DATABASE_URL,
    "TEST_DATABASE_URL is required; use a test PostgreSQL database",
  );
  const url = new URL(process.env.TEST_DATABASE_URL),
    schema = `nodepay_test_${Date.now()}`;
  process.env.DATABASE_URL = url.toString();
  const admin = new Database();
  await admin.query(`CREATE SCHEMA ${schema}`);
  url.searchParams.set("options", `-csearch_path=${schema}`);
  process.env.DATABASE_URL = url.toString();
  const db = new Database();
  const memory = new Map();
  const cache = {
    get: async (key) => memory.get(key),
    set: async (k, v) => memory.set(k, v),
    delete: async (k) => memory.delete(k),
    client: { set: async () => "OK", eval: async () => 1 },
  };
  const auth = new AuthService(db, cache),
    ledger = new LedgerService(db, new Metrics());
  const fetchBefore = global.fetch;
  try {
    await db.query(readFileSync("infrastructure/postgres/init.sql", "utf8"));
    let apiKey, merchant;
    await t.test(
      "merchant/key creation, cache validation, expiry and revocation",
      async () => {
        const created = await auth.create({
          merchant_name: "Integration",
          merchant_email: `${ulid()}@example.com`,
        });
        apiKey = created.api_key;
        const valid = await auth.validate({ api_key: apiKey });
        merchant = valid.MerchantID;
        assert.equal(valid.Valid, true);
        assert.equal(valid.Scope, "full");
        assert.equal(
          (await auth.validate({ api_key: apiKey })).MerchantID,
          merchant,
        );
        const key = (
          await db.query("SELECT * FROM api_keys WHERE merchant_id=$1", [
            merchant,
          ])
        ).rows[0];
        assert.notEqual(key.key_hash, apiKey);
        await auth.revoke(key.id, { reason: "test" });
        await assert.rejects(
          auth.validate({ api_key: apiKey }),
          (e) => e.getStatus() === 403,
        );
        const expired = await auth.create({
          merchant_name: "Expired",
          merchant_email: `${ulid()}@example.com`,
        });
        await db.query(
          "UPDATE api_keys SET expires_at=NOW()-INTERVAL '1 hour' WHERE merchant_id<>$1",
          [merchant],
        );
        await assert.rejects(
          auth.validate({ api_key: expired.api_key }),
          (e) => e.getStatus() === 401,
        );
      },
    );
    const event = (payment = ulid(), amount = 100n) => ({
      id: ulid(),
      type: "payment.succeeded",
      version: "1.0",
      timestamp: new Date().toISOString(),
      source: "payment-service",
      data: {
        payment_id: payment,
        merchant_id: merchant,
        amount,
        currency: "NGN",
        status: "completed",
      },
    });
    await t.test(
      "concurrent duplicate events post once even with different event IDs",
      async () => {
        const e = event(ulid(), 9007199254740993n);
        await Promise.all(
          Array.from({ length: 20 }, () => ledger.handle({ ...e, id: ulid() })),
        );
        assert.equal(
          (
            await db.query(
              "SELECT count(*) FROM journals WHERE payment_id=$1",
              [e.data.payment_id],
            )
          ).rows[0].count,
          "2",
        );
        assert.equal(
          (await ledger.balance(merchant)).Pending,
          9007199254740993n,
        );
        assert.equal((await ledger.verify(merchant)).balanced, true);
      },
    );
    await t.test(
      "overflow rolls back both journals and processed marker",
      async () => {
        await db.query(
          "UPDATE merchant_balances SET pending=9223372036854775807 WHERE merchant_id=$1",
          [merchant],
        );
        const e = event(ulid(), 1n);
        await assert.rejects(ledger.handle(e));
        assert.equal(
          (
            await db.query("SELECT 1 FROM processed_events WHERE event_id=$1", [
              e.id,
            ])
          ).rowCount,
          0,
        );
        assert.equal(
          (
            await db.query("SELECT 1 FROM journals WHERE payment_id=$1", [
              e.data.payment_id,
            ])
          ).rowCount,
          0,
        );
        await db.query(
          "UPDATE merchant_balances SET pending=0 WHERE merchant_id=$1",
          [merchant],
        );
      },
    );
    let calls = 0;
    const payments = new PaymentService(db, cache, new Metrics());
    const sent = [];
    payments.producer.send = async (message) => sent.push(message);
    process.env.BANK_MOCK_URL = "http://mock";
    process.env.INTERNAL_AUTH_SECRET = "test-secret";
    global.fetch = async () => {
      calls++;
      await new Promise((r) => setTimeout(r, 30));
      return {
        ok: true,
        json: async () => ({ success: true, reference: "bank-ref" }),
      };
    };
    const input = {
      amount: 9223372036854775807n,
      customer_email: "customer@example.com",
      customer_name: "Customer",
      idempotency_key: ulid(),
      metadata: { source: "integration", large: 9223372036854775807n },
    };
    await t.test(
      "simultaneous payment requests authorize once and replay the exact int64 result",
      async () => {
        const results = await Promise.allSettled(
          Array.from({ length: 12 }, () => payments.create(merchant, input)),
        );
        assert.equal(calls, 1);
        assert.ok(results.some((r) => r.status === "fulfilled"));
        const replay = await payments.create(merchant, input);
        assert.equal(replay.Amount, 9223372036854775807n);
        assert.equal(replay.BankReference, "bank-ref");
        assert.equal(json.parse(replay.Metadata).large, 9223372036854775807n);
        assert.equal(calls, 1);
        assert.equal(
          (
            await db.query(
              "SELECT count(*) FROM payments WHERE idempotency_key=$1",
              [input.idempotency_key],
            )
          ).rows[0].count,
          "1",
        );
        assert.ok(sent[0].messages[0].value.includes("9223372036854775807"));
        await assert.rejects(
          payments.get("different-merchant", replay.ID),
          (e) => e.getStatus() === 404,
        );
      },
    );
    await t.test(
      "declines and provider failures persist failed state and replay without bank calls",
      async () => {
        global.fetch = async () => ({
          ok: true,
          json: async () => ({ success: false, message: "declined" }),
        });
        const declined = { ...input, idempotency_key: ulid() };
        await assert.rejects(
          payments.create(merchant, declined),
          (e) => e.getStatus() === 400,
        );
        assert.equal(
          (await payments.create(merchant, declined)).Status,
          "failed",
        );
        global.fetch = async () => {
          throw Error("unavailable");
        };
        const failed = { ...input, idempotency_key: ulid() };
        await assert.rejects(
          payments.create(merchant, failed),
          (e) => e.getStatus() === 503,
        );
        assert.equal(
          (await payments.create(merchant, failed)).Status,
          "failed",
        );
      },
    );
    await t.test(
      "unpublished final events recover with a stable identity",
      async () => {
        const row = (
          await db.query("SELECT * FROM payments WHERE idempotency_key=$1", [
            input.idempotency_key,
          ])
        ).rows[0];
        await db.query(
          "UPDATE payments SET event_published=false WHERE id=$1",
          [row.id],
        );
        const before = sent.length;
        await payments.recover();
        assert.ok(sent.length > before);
        assert.equal(json.parse(sent.at(-1).messages[0].value).id, row.id);
        assert.equal(
          (
            await db.query("SELECT event_published FROM payments WHERE id=$1", [
              row.id,
            ])
          ).rows[0].event_published,
          true,
        );
      },
    );
    await t.test(
      "HTTP routes, raw-body signatures and validation envelopes",
      async () => {
        global.fetch = fetchBefore;
        const { Cache, bootstrap, sha256, hmac } = require("@nodepay/shared");
        const { AuthModule } = require("../services/auth/dist/main");
        const originalInit = Cache.prototype.onModuleInit;
        const originalGet = Cache.prototype.get,
          originalSet = Cache.prototype.set;
        Cache.prototype.onModuleInit = async () => {};
        Cache.prototype.get = cache.get;
        Cache.prototype.set = cache.set;
        process.env.APP_PORT = "0";
        let app;
        try {
          app = await bootstrap(AuthModule, "auth", 0);
          const base = await app.getUrl();
          const request = async (
            raw,
            signed = true,
            path = "/api/v1/auth/keys/",
          ) => {
            const timestamp = String(Math.floor(Date.now() / 1000));
            const hash = sha256(raw);
            const signature = hmac(
              ["POST", path, timestamp, "", "", hash].join("\n"),
              process.env.INTERNAL_AUTH_SECRET,
            );
            return fetchBefore(base + path, {
              method: "POST",
              body: raw,
              headers: {
                "content-type": "application/json",
                ...(signed
                  ? {
                      "x-internal-timestamp": timestamp,
                      "x-internal-body-sha256": hash,
                      "x-internal-signature": signature,
                    }
                  : {}),
              },
            });
          };
          const raw = `{ "merchant_name": "HTTP", "merchant_email": "${ulid()}@example.com" }`;
          const response = await request(raw);
          assert.equal(response.status, 201);
          assert.match((await response.json()).api_key, /^pk_live_/);
          assert.equal((await request(raw, false)).status, 401);
          const invalid = await request(
            '{"merchant_name":"HTTP","unknown":true}',
          );
          assert.equal(invalid.status, 400);
          assert.equal((await invalid.json()).error.code, "validation_error");
          assert.equal((await request("{")).status, 400);
          const missing = await request("{}", true, "/missing");
          assert.equal(missing.status, 404);
          assert.equal((await missing.json()).error.code, "not_found");
          assert.equal((await fetchBefore(base + "/health")).status, 200);
        } finally {
          await app?.close();
          delete process.env.APP_PORT;
          Cache.prototype.onModuleInit = originalInit;
          Cache.prototype.get = originalGet;
          Cache.prototype.set = originalSet;
        }
      },
    );
  } finally {
    global.fetch = fetchBefore;
    await db.onApplicationShutdown();
    await admin.query(`DROP SCHEMA ${schema} CASCADE`);
    await admin.onApplicationShutdown();
  }
});
