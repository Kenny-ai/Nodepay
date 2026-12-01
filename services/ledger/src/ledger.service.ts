import {
  Inject,
  Injectable,
  Logger,
  OnModuleInit,
  OnModuleDestroy,
} from "@nestjs/common";
import {
  Database,
  Metrics,
  integer,
  object,
  text,
  invalid,
  ulid,
  kafka,
  topic,
  hmac,
  equal,
  json,
} from "@nodepay/shared";
import {
  context,
  propagation,
  trace,
  SpanStatusCode,
} from "@opentelemetry/api";
export function validateEvent(value: unknown) {
  const e = object(value, [
    "id",
    "type",
    "version",
    "timestamp",
    "source",
    "data",
  ]);
  e.id = text(e.id, "id");
  if (typeof e.type === "string") e.type = e.type.trim();
  if (typeof e.source === "string") e.source = e.source.trim();
  if (
    (e.timestamp !== undefined && !Number.isFinite(Date.parse(e.timestamp))) ||
    e.type !== "payment.succeeded" ||
    e.source !== "payment-service"
  )
    invalid("invalid payment succeeded event");
  const d = object(e.data, [
    "payment_id",
    "merchant_id",
    "amount",
    "currency",
    "status",
    "customer_email",
    "customer_name",
    "bank_reference",
    "failed_reason",
  ]);
  d.payment_id = text(d.payment_id, "payment_id");
  d.merchant_id = text(d.merchant_id, "merchant_id");
  if (typeof d.currency === "string") d.currency = d.currency.trim();
  if (typeof d.status === "string") d.status = d.status.trim();
  if (d.currency !== "NGN" || d.status !== "completed")
    invalid("invalid payment succeeded event");
  integer(d.amount);
  return e;
}
@Injectable()
export class LedgerService {
  private readonly entries;
  constructor(
    @Inject(Database) private readonly db: Database,
    @Inject(Metrics) metrics: Metrics,
  ) {
    this.entries = metrics.counter("journal_entries_total", ["entry_type"]);
  }
  async handle(value: unknown) {
    const event = validateEvent(value),
      d = event.data,
      amount = integer(d.amount);
    const inserted = await this.db.transaction(async (tx) => {
      // Serialize all writers for this payment, including HTTP and Kafka delivery.
      await tx.query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", [
        `ledger:${d.merchant_id}:${d.payment_id}`,
      ]);
      const claimed = await tx.query(
        "INSERT INTO processed_events(event_id,merchant_id,event_type) VALUES($1,$2,$3) ON CONFLICT(event_id) DO NOTHING RETURNING event_id",
        [event.id, d.merchant_id, event.type],
      );
      if (!claimed.rowCount) return false;
      // Also handles historical Go events republished with a different event ID.
      if (
        (
          await tx.query(
            "SELECT 1 FROM journals WHERE merchant_id=$1 AND payment_id=$2 LIMIT 1",
            [d.merchant_id, d.payment_id],
          )
        ).rowCount
      )
        return false;
      for (const kind of ["debit", "credit"])
        await tx.query(
          "INSERT INTO journals(id,merchant_id,payment_id,entry_type,amount,currency,description) VALUES($1,$2,$3,$4,$5,$6,$7)",
          [
            ulid(),
            d.merchant_id,
            d.payment_id,
            kind,
            amount.toString(),
            d.currency,
            `Payment succeeded - ${kind}`,
          ],
        );
      await tx.query(
        `INSERT INTO merchant_balances(merchant_id,pending,currency,updated_at) VALUES($1,$2,'NGN',NOW())
        ON CONFLICT(merchant_id) DO UPDATE SET pending=merchant_balances.pending+EXCLUDED.pending,updated_at=NOW()`,
        [d.merchant_id, amount.toString()],
      );
      return true;
    });
    if (inserted) {
      this.entries.inc({ entry_type: "debit" });
      this.entries.inc({ entry_type: "credit" });
    }
    return { message: "payment succeeded event handled" };
  }
  async balance(merchant: string) {
    const row = (
      await this.db.query(
        "SELECT * FROM merchant_balances WHERE merchant_id=$1",
        [merchant],
      )
    ).rows[0];
    return {
      MerchantID: merchant,
      Available: BigInt(row?.available || 0),
      Pending: BigInt(row?.pending || 0),
      Currency: row?.currency || "NGN",
      UpdatedAt: row?.updated_at || new Date(),
    };
  }
  async verify(merchant: string) {
    // One SQL snapshot prevents concurrent posting from causing a false mismatch.
    const row = (
      await this.db.query(
        `SELECT COALESCE((SELECT available FROM merchant_balances WHERE merchant_id=$1),0)::text AS available,
      COALESCE((SELECT SUM(CASE WHEN entry_type='credit' THEN amount ELSE -amount END) FROM journals WHERE merchant_id=$1),0)::text AS computed`,
        [merchant],
      )
    ).rows[0];
    return {
      merchant_id: merchant,
      balanced: BigInt(row.available) === BigInt(row.computed),
    };
  }
}
@Injectable()
export class LedgerConsumer implements OnModuleInit, OnModuleDestroy {
  private readonly consumer = kafka().consumer({
    groupId: process.env.KAFKA_GROUP_ID || "ledger-service",
  });
  private readonly log = new Logger(LedgerConsumer.name);
  private readonly consumed;
  private readonly lag;
  constructor(
    @Inject(LedgerService) private readonly ledger: LedgerService,
    @Inject(Metrics) metrics: Metrics,
  ) {
    this.consumed = metrics.counter("kafka_consume_total", ["topic", "status"]);
    this.lag = metrics.gauge("kafka_consumer_lag", ["topic"]);
  }
  async onModuleInit() {
    await this.consumer.connect();
    // A fresh broker can report UNKNOWN_TOPIC while auto-created topics acquire leaders.
    for (let attempt = 0; ; attempt++) {
      try {
        await this.consumer.subscribe({
          topics: [...new Set([topic(), "payment.succeeded"])],
          fromBeginning: true,
        });
        break;
      } catch (error: any) {
        if (error.type !== "UNKNOWN_TOPIC_OR_PARTITION" || attempt >= 29)
          throw error;
        this.log.warn("Waiting for Kafka topic metadata");
        await new Promise((resolve) => setTimeout(resolve, 1000));
      }
    }
    await this.consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      eachBatch: async ({
        batch,
        heartbeat,
        isRunning,
        isStale,
        resolveOffset,
      }) => {
        for (const message of batch.messages) {
          if (!isRunning() || isStale()) return;
          const t = batch.topic;
          this.lag.set(
            { topic: t },
            Math.max(
              0,
              Number(BigInt(batch.highWatermark) - BigInt(message.offset) - 1n),
            ),
          );
          const carrier = Object.fromEntries(
            Object.entries(message.headers || {}).map(([k, v]) => [
              k,
              v?.toString(),
            ]),
          );
          const ctx = propagation.extract(context.active(), carrier);
          await context.with(ctx, () =>
            trace
              .getTracer("ledger-service/kafka")
              .startActiveSpan("consume payment event", async (span) => {
                try {
                  const payload = message.value;
                  if (
                    !payload ||
                    !equal(carrier["x-event-signature"] || "", hmac(payload))
                  ) {
                    this.log.warn("Discarded event with invalid signature");
                    this.consumed.inc({ topic: t, status: "failed" });
                  } else {
                    let event: any;
                    try {
                      event = json.parse(payload.toString());
                    } catch {
                      this.log.warn("Discarded malformed event");
                    }
                    if (event?.type === "payment.succeeded") {
                      // Retry this offset in place. Committing a later offset would skip a failed posting.
                      while (isRunning() && !isStale()) {
                        try {
                          await this.ledger.handle(event);
                          break;
                        } catch (e: any) {
                          if (e.getStatus?.() === 400) {
                            this.log.warn("Discarded invalid payment event");
                            break;
                          }
                          this.consumed.inc({ topic: t, status: "failed" });
                          this.log.error(
                            "Ledger posting failed; retrying current offset",
                            e,
                          );
                          await new Promise((resolve) =>
                            setTimeout(resolve, 1000),
                          );
                          await heartbeat();
                        }
                      }
                    }
                    this.consumed.inc({ topic: t, status: "success" });
                  }
                  if (!isRunning() || isStale()) return;
                  await heartbeat();
                  await this.consumer.commitOffsets([
                    {
                      topic: t,
                      partition: batch.partition,
                      offset: (BigInt(message.offset) + 1n).toString(),
                    },
                  ]);
                  resolveOffset(message.offset);
                } catch (e) {
                  span.setStatus({ code: SpanStatusCode.ERROR });
                  throw e;
                } finally {
                  span.end();
                }
              }),
          );
        }
      },
    });
  }

  async onModuleDestroy() {
    await this.consumer.stop();
    await this.consumer.disconnect();
  }
}
