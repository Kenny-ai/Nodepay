const { test } = require("node:test");
const assert = require("node:assert/strict");
const { createHash, createHmac, randomUUID } = require("node:crypto");
require("dotenv").config({ quiet: true });
const secret =
  process.env.INTERNAL_AUTH_SECRET ||
  "local-dev-internal-auth-secret-32chars-min";
const base = {
  auth: process.env.TEST_AUTH_URL || "http://localhost:4001",
  payment: process.env.TEST_PAYMENT_URL || "http://localhost:4002",
  ledger: process.env.TEST_LEDGER_URL || "http://localhost:4003",
  gateway: process.env.TEST_GATEWAY_URL || "http://localhost:3000",
};
async function call(service, path, method = "GET", body, merchant = "") {
  const raw = body === undefined ? "" : JSON.stringify(body),
    timestamp = String(Math.floor(Date.now() / 1000)),
    requestId = randomUUID();
  const hash = createHash("sha256").update(raw).digest("hex");
  const signature = createHmac("sha256", secret)
    .update([method, path, timestamp, requestId, merchant, hash].join("\n"))
    .digest("hex");
  const response = await fetch(base[service] + path, {
    method,
    body: raw || undefined,
    headers: {
      "content-type": "application/json",
      "x-request-id": requestId,
      "x-merchant-id": merchant,
      "x-internal-timestamp": timestamp,
      "x-internal-body-sha256": hash,
      "x-internal-signature": signature,
    },
    signal: AbortSignal.timeout(20000),
  });
  return { status: response.status, body: await response.json() };
}
test("running NestJS services: authentication, payments, Kafka ledger and gateway", async () => {
  for (const service of ["auth", "payment", "ledger"]) {
    assert.equal((await fetch(base[service] + "/health")).status, 200);
    assert.equal((await fetch(base[service] + "/metrics")).status, 200);
  }
  const unsigned = await fetch(base.auth + "/api/v1/auth/internal/validate", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: '{"api_key":"invalid"}',
  });
  assert.equal(unsigned.status, 401);
  const created = await call("auth", "/api/v1/auth/keys/", "POST", {
    merchant_name: "E2E",
    merchant_email: `${randomUUID()}@example.com`,
  });
  assert.equal(created.status, 201, JSON.stringify(created.body));
  const key = created.body.api_key;
  const valid = await call("auth", "/api/v1/auth/internal/validate", "POST", {
    api_key: key,
  });
  assert.equal(valid.status, 200);
  const merchant = valid.body.MerchantID;
  let payment, input;
  for (let attempt = 0; attempt < 10; attempt++) {
    input = {
      amount: 100,
      customer_email: "customer@example.com",
      customer_name: "E2E",
      idempotency_key: randomUUID(),
      metadata: { source: "e2e" },
    };
    const response = await call(
      "payment",
      "/payments/",
      "POST",
      input,
      merchant,
    );
    if (response.status === 201 && response.body.Status === "completed") {
      payment = response.body;
      break;
    }
    assert.ok([400, 503].includes(response.status), JSON.stringify(response));
  }
  assert.ok(payment, "expected at least one bank authorization to succeed");
  const replay = await call("payment", "/payments/", "POST", input, merchant);
  assert.equal(replay.status, 201);
  assert.equal(replay.body.ID, payment.ID);
  assert.equal(
    (
      await call(
        "payment",
        `/payments/${payment.ID}`,
        "GET",
        undefined,
        "other",
      )
    ).status,
    404,
  );
  assert.equal(
    (await call("payment", "/payments/?limit=101", "GET", undefined, merchant))
      .status,
    400,
  );
  let balance;
  for (let attempt = 0; attempt < 40; attempt++) {
    balance = await call("ledger", "/balance/", "GET", undefined, merchant);
    if (balance.body.Pending === 100) break;
    await new Promise((r) => setTimeout(r, 500));
  }
  assert.equal(
    balance.body.Pending,
    100,
    "Kafka delivery should post the successful payment once",
  );
  assert.equal(
    (await call("ledger", "/balance/verify", "GET", undefined, merchant)).body
      .balanced,
    true,
  );
  // Send another payment only after the first posting: the consumer must advance its cursor.
  let second;
  for (let attempt = 0; attempt < 10; attempt++) {
    const response = await call(
      "payment",
      "/payments/",
      "POST",
      { ...input, idempotency_key: randomUUID() },
      merchant,
    );
    if (response.status === 201 && response.body.Status === "completed") {
      second = response.body;
      break;
    }
    assert.ok([400, 503].includes(response.status), JSON.stringify(response));
  }
  assert.ok(second, "expected a second successful payment");
  for (let attempt = 0; attempt < 40; attempt++) {
    balance = await call("ledger", "/balance/", "GET", undefined, merchant);
    if (balance.body.Pending === 200) break;
    await new Promise((r) => setTimeout(r, 500));
  }
  assert.equal(
    balance.body.Pending,
    200,
    "consumer should advance to the next payment event",
  );
  const gateway = await fetch(base.gateway + `/v1/payments/${payment.ID}`, {
    headers: { authorization: `Bearer ${key}` },
  });
  assert.equal(gateway.status, 200);
  const data = await gateway.json();
  assert.equal(data.ID || data.id, payment.ID);
  const unauthorized = await fetch(base.gateway + "/v1/payments");
  assert.equal(unauthorized.status, 401);
});
