import { test } from "node:test";
import assert from "node:assert/strict";
import { validateEvent } from "./ledger.service";
export const event = {
  id: "event",
  type: "payment.succeeded",
  source: "payment-service",
  version: "1.0",
  timestamp: new Date().toISOString(),
  data: {
    payment_id: "p",
    merchant_id: "m",
    amount: 100,
    currency: "NGN",
    status: "completed",
  },
};
test("accepts only valid completed NGN payment events", () => {
  assert.equal(validateEvent(event).id, "event");
  for (const patch of [
    { status: "failed" },
    { amount: -1 },
    { amount: 1.5 },
    { currency: "USD" },
    { merchant_id: "" },
  ])
    assert.throws(() =>
      validateEvent({ ...event, data: { ...event.data, ...patch } }),
    );
  assert.throws(() => validateEvent({ ...event, source: "untrusted" }));
});
import { LedgerConsumer } from "./ledger.service";
import { Metrics, json, hmac } from "@nodepay/shared";
test("Kafka processing retries a failed database posting before committing its offset", async () => {
  process.env.INTERNAL_AUTH_SECRET = "test-secret";
  let attempts = 0;
  const consumer = new LedgerConsumer(
    {
      handle: async () => {
        if (++attempts === 1)
          throw new Error("database temporarily unavailable");
      },
    } as any,
    new Metrics(),
  );
  let config: any;
  const commits: any[] = [];
  const resolved: string[] = [];
  const client = (consumer as any).consumer;
  client.connect = async () => {};
  client.subscribe = async () => {};
  client.run = async (value: any) => {
    config = value;
  };
  client.commitOffsets = async (value: any) => {
    assert.equal(attempts, 2);
    commits.push(value);
  };
  await consumer.onModuleInit();
  const payload = json.stringify(event);
  await config.eachBatch({
    batch: {
      topic: "payments",
      partition: 0,
      highWatermark: "43",
      messages: [
        {
          offset: "42",
          value: Buffer.from(payload),
          headers: { "x-event-signature": Buffer.from(hmac(payload)) },
        },
      ],
    },
    resolveOffset: (offset: string) => {
      assert.equal(commits.length, 1);
      resolved.push(offset);
    },
    heartbeat: async () => {},
    isRunning: () => true,
    isStale: () => false,
  });
  assert.equal(commits[0][0].offset, "43");
  assert.deepEqual(resolved, ["42"]);
  assert.equal(config.autoCommit, false);
});

test("consumer retries the fresh-broker topic creation race", async () => {
  const consumer = new LedgerConsumer({} as any, new Metrics());
  const client = (consumer as any).consumer;
  let attempts = 0,
    started = false;
  client.connect = async () => {};
  client.subscribe = async () => {
    if (++attempts === 1) throw { type: "UNKNOWN_TOPIC_OR_PARTITION" };
  };
  client.run = async () => {
    started = true;
  };
  await consumer.onModuleInit();
  assert.equal(attempts, 2);
  assert.equal(started, true);
});
