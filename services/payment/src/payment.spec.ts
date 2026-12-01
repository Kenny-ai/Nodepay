import { test } from "node:test";
import assert from "node:assert/strict";
import { Metrics } from "@nodepay/shared";
import { PaymentService, cacheKey, paymentView } from "./payment.service";
const row = {
  id: "PAYMENT",
  merchant_id: "m",
  amount: "9223372036854775807",
  currency: "NGN",
  status: "completed",
  idempotency_key: "k",
  metadata: {},
  updated_at: new Date(),
  event_published: false,
};
test("retains Go field casing and exact integer values", () => {
  assert.equal(paymentView(row).Amount, 9223372036854775807n);
  assert.equal(paymentView(row).ID, "PAYMENT");
});
test("retains merchant-scoped Go Redis key format", () => {
  assert.equal(cacheKey("m", "k"), "idem:m:8254c329a928");
  assert.notEqual(cacheKey("other", "k"), cacheKey("m", "k"));
});
test("republication retains stable identity and merchant partition key", async () => {
  process.env.INTERNAL_AUTH_SECRET = "test";
  const sent: any[] = [];
  const service = new PaymentService(
    { query: async () => ({ rows: [] }) } as any,
    {} as any,
    new Metrics(),
  );
  (service as any).producer.send = async (message: any) => {
    sent.push(message);
  };
  await service.publish(row);
  await service.publish(row);
  assert.equal(JSON.parse(sent[0].messages[0].value).id, "PAYMENT");
  assert.equal(sent[0].messages[0].value, sent[1].messages[0].value);
  assert.equal(sent[0].messages[0].key, "m");
  assert.ok(sent[0].messages[0].headers["x-event-signature"]);
});
test("existing processing payment returns conflict and cannot reauthorize", async () => {
  const service = new PaymentService(
    {
      query: async () => ({ rows: [{ ...row, status: "processing" }] }),
    } as any,
    { get: async () => null } as any,
    new Metrics(),
  );
  await assert.rejects(
    service.create("m", {
      amount: 100,
      customer_email: "t@example.com",
      customer_name: "t",
      idempotency_key: "k",
    }),
    (e: any) => e.getStatus() === 409,
  );
});

test("final cached responses replay without database access", async () => {
  const service = new PaymentService(
    {
      query: async () => {
        throw new Error("database must not be read");
      },
    } as any,
    {
      get: async () =>
        '{"ID":"PAYMENT","MerchantID":"m","IdempotencyKey":"k","Status":"completed","Amount":100}',
    } as any,
    new Metrics(),
  );
  assert.equal((await service.lookup("m", "k")).ID, "PAYMENT");
});

test("JSON string metadata retains its serialized JSON representation", () => {
  assert.equal(paymentView({ ...row, metadata: "hello" }).Metadata, '"hello"');
});
