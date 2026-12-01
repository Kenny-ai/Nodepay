import {
  Inject,
  Injectable,
  Logger,
  OnModuleInit,
  OnModuleDestroy,
} from "@nestjs/common";
import {
  Cache,
  Database,
  Metrics,
  fail,
  sha256,
  text,
  email,
  object,
  integer,
  ulid,
  json,
  kafka,
  topic,
  hmac,
} from "@nodepay/shared";
import { context, propagation } from "@opentelemetry/api";
const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
export function cacheKey(merchant: string, key: string) {
  return `idem:${merchant}:${sha256(key.trim()).slice(0, 12)}`;
}
export function paymentView(row: any) {
  return {
    ID: row.id,
    MerchantID: row.merchant_id,
    Amount: BigInt(row.amount),
    Currency: row.currency,
    Status: row.status,
    IdempotencyKey: row.idempotency_key,
    CustomerEmail: row.customer_email,
    CustomerName: row.customer_name,
    Metadata: json.stringify(row.metadata),
    BankReference: row.bank_reference || "",
    FailedReason: row.failed_reason || "",
    EventPublished: row.event_published,
    CreatedAt: row.created_at,
    UpdatedAt: row.updated_at,
  };
}
@Injectable()
export class PaymentService implements OnModuleInit, OnModuleDestroy {
  private readonly producer = kafka().producer();
  private timer?: NodeJS.Timeout;
  private recovery?: Promise<void>;
  private readonly log = new Logger(PaymentService.name);
  private readonly payments;
  private readonly bankCalls;
  private readonly bankDuration;
  private readonly duration;
  private readonly publishes;
  private readonly recoveryRuns;
  private readonly recovered;
  private readonly hits;
  constructor(
    @Inject(Database) private readonly db: Database,
    @Inject(Cache) private readonly cache: Cache,
    @Inject(Metrics) metrics: Metrics,
  ) {
    this.payments = metrics.counter("payments_total", ["status", "currency"]);
    this.bankCalls = metrics.counter("bank_calls_total", ["result"]);
    this.bankDuration = metrics.histogram("bank_call_duration_seconds");
    this.duration = metrics.histogram("payment_duration_seconds");
    this.publishes = metrics.counter("kafka_publish_total", [
      "topic",
      "status",
    ]);
    this.recoveryRuns = metrics.counter("recovery_job_runs_total");
    this.recovered = metrics.counter("recovery_job_events_total");
    this.hits = metrics.counter("idempotency_cache_hits_total");
  }
  async onModuleInit() {
    await this.producer.connect();
    this.timer = setInterval(() => {
      if (!this.recovery)
        this.recovery = this.recover()
          .catch((e) => this.log.error(e))
          .finally(() => {
            this.recovery = undefined;
          });
    }, 30000);
  }
  async onModuleDestroy() {
    clearInterval(this.timer);
    await this.recovery;
    await this.producer.disconnect();
  }
  async lookup(merchant: string, key: string) {
    // Replay final cached results; stale processing entries must consult durable state.
    const saved = await this.cache.get(cacheKey(merchant, key));
    if (saved) {
      try {
        const p = json.parse(saved);
        if (
          p.MerchantID === merchant &&
          p.IdempotencyKey === key &&
          ["completed", "failed"].includes(p.Status)
        ) {
          this.hits.inc();
          return p;
        }
      } catch {
        /* A malformed cache entry must not prevent database recovery. */
      }
    }
    const row = (
      await this.db.query(
        "SELECT * FROM payments WHERE merchant_id=$1 AND idempotency_key=$2",
        [merchant, key],
      )
    ).rows[0];
    if (!row) return null;
    if (!["completed", "failed"].includes(row.status))
      fail(409, "conflict", "request is still processing");
    return paymentView(row);
  }
  async create(merchant: string, value: unknown, headerKey?: string) {
    const end = this.duration.startTimer();
    try {
      return await this.createPayment(merchant, value, headerKey);
    } finally {
      end();
    }
  }
  private async createPayment(
    merchant: string,
    value: unknown,
    headerKey?: string,
  ) {
    const input = object(value, [
      "amount",
      "customer_email",
      "customer_name",
      "metadata",
      "idempotency_key",
    ]);
    const amount = integer(input.amount),
      customerEmail = email(input.customer_email, "customer_email"),
      customerName = text(input.customer_name, "customer_name");
    const key = text(input.idempotency_key || headerKey, "idempotency_key");
    if (key.length > 255)
      fail(
        400,
        "validation_error",
        "idempotency_key must be at most 255 characters",
      );
    const existing = await this.lookup(merchant, key);
    if (existing) return existing;
    const ck = cacheKey(merchant, key),
      token = ulid(),
      lock = `lock:${ck}`;
    let acquired = false;
    try {
      acquired =
        (await this.cache.client.set(lock, token, "PX", 15000, "NX")) === "OK";
    } catch {
      /* Database unique constraint still prevents duplicate authorizations. */
    }
    if (!acquired) {
      for (const ms of [100, 200, 400, 800, 1600]) {
        await delay(ms);
        try {
          const found = await this.lookup(merchant, key);
          if (found) return found;
        } catch (e: any) {
          if (e.getStatus?.() !== 409) throw e;
        }
      }
      // Redis may be unavailable; claim the durable unique key before contacting the bank.
    }
    try {
      const row = await this.db.transaction(async (tx) => {
        const claimed = await tx.query(
          `INSERT INTO payments(id,merchant_id,amount,currency,status,idempotency_key,customer_email,customer_name,metadata,bank_reference)
          VALUES($1,$2,$3,'NGN','processing',$4,$5,$6,$7,$8) ON CONFLICT(merchant_id,idempotency_key) DO NOTHING RETURNING *`,
          [
            ulid(),
            merchant,
            amount.toString(),
            key,
            customerEmail,
            customerName,
            json.stringify(input.metadata === undefined ? {} : input.metadata),
            ulid(),
          ],
        );
        if (!claimed.rowCount) return null;
        const p = paymentView(claimed.rows[0]);
        await tx.query(
          `INSERT INTO idem_keys(key,merchant_id,response_body,expires_at) VALUES($1,$2,$3,NOW()+INTERVAL '24 hours')
          ON CONFLICT(key) DO UPDATE SET response_body=EXCLUDED.response_body, expires_at=EXCLUDED.expires_at`,
          [ck, merchant, json.stringify(p)],
        );
        return claimed.rows[0];
      });
      if (!row) {
        const found = await this.lookup(merchant, key);
        if (found) return found;
        fail(409, "conflict", "request is still processing");
      }
      let bank:
        { success: boolean; reference: string; message: string } | undefined;
      let providerFailed = false;
      const bankEnd = this.bankDuration.startTimer();
      try {
        const response = await fetch(
          `${process.env.BANK_MOCK_URL!.replace(/\/$/, "")}/bank/authorize`,
          {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            signal: AbortSignal.timeout(10000),
          },
        );
        if (!response.ok)
          throw new Error("provider returned non-success status");
        bank = (await response.json()) as typeof bank;
        if (
          !bank ||
          typeof bank.success !== "boolean" ||
          (bank.success && typeof bank.reference !== "string")
        )
          throw new Error("invalid provider response");
      } catch {
        providerFailed = true;
      } finally {
        bankEnd();
      }
      const success = !providerFailed && bank!.success;
      const reason = providerFailed
        ? "payment provider unavailable"
        : success
          ? ""
          : bank!.message || "payment declined";
      this.bankCalls.inc({
        result: providerFailed
          ? "unreachable"
          : success
            ? "success"
            : "declined",
      });
      const completed = await this.db.transaction(async (tx) => {
        const updated = (
          await tx.query(
            `UPDATE payments SET status=$2,bank_reference=$3,failed_reason=$4,updated_at=NOW() WHERE id=$1 RETURNING *`,
            [
              row.id,
              success ? "completed" : "failed",
              success ? bank!.reference : row.bank_reference,
              reason,
            ],
          )
        ).rows[0];
        await tx.query(`UPDATE idem_keys SET response_body=$2 WHERE key=$1`, [
          ck,
          json.stringify(paymentView(updated)),
        ]);
        return updated;
      });
      const result = paymentView(completed);
      await this.cache.set(ck, json.stringify(result), 86400000);
      this.payments.inc({
        status: success ? "succeeded" : "failed",
        currency: "NGN",
      });
      try {
        await this.publish(completed);
      } catch (e) {
        this.log.error("Event publication failed; recovery will retry", e);
      }
      if (providerFailed)
        fail(
          503,
          "payment_provider_unavailable",
          "payment provider is temporarily unavailable",
        );
      if (!success)
        fail(
          400,
          "payment_failed",
          `payment authorization declined: ${reason}`,
        );
      return result;
    } finally {
      if (acquired) {
        try {
          await this.cache.client.eval(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            1,
            lock,
            token,
          );
        } catch {
          /* TTL releases the lock. */
        }
      }
    }
  }
  async get(merchant: string, id: string) {
    const row = (
      await this.db.query(
        "SELECT * FROM payments WHERE id=$1 AND merchant_id=$2",
        [id, merchant],
      )
    ).rows[0];
    if (!row) fail(404, "not_found", "payment not found");
    return paymentView(row);
  }
  async list(merchant: string, page: number, limit: number) {
    return (
      await this.db.query(
        "SELECT * FROM payments WHERE merchant_id=$1 ORDER BY created_at DESC,id DESC LIMIT $2 OFFSET $3",
        [merchant, limit, ((BigInt(page) - 1n) * BigInt(limit)).toString()],
      )
    ).rows.map(paymentView);
  }
  async publish(row: any) {
    // Stable IDs let consumers deduplicate publication retries.
    const event = {
      id: row.id,
      type: row.status === "failed" ? "payment.failed" : "payment.succeeded",
      version: "1.0",
      timestamp: new Date(row.updated_at).toISOString(),
      source: "payment-service",
      data: {
        payment_id: row.id,
        merchant_id: row.merchant_id,
        amount: BigInt(row.amount),
        currency: row.currency,
        status: row.status,
        customer_email: row.customer_email,
        customer_name: row.customer_name,
        bank_reference: row.bank_reference || "",
        failed_reason: row.failed_reason || "",
      },
    };
    const payload = json.stringify(event),
      headers: Record<string, string> = { "x-event-signature": hmac(payload) };
    propagation.inject(context.active(), headers);
    try {
      await this.producer.send({
        topic: topic(),
        acks: -1,
        messages: [{ key: row.merchant_id, value: payload, headers }],
      });
      await this.db.query(
        "UPDATE payments SET event_published=true WHERE id=$1",
        [row.id],
      );
      this.publishes.inc({ topic: topic(), status: "success" });
    } catch (e) {
      this.publishes.inc({ topic: topic(), status: "failed" });
      throw e;
    }
  }
  async recover() {
    this.recoveryRuns.inc();
    const rows = (
      await this.db.query(
        "SELECT * FROM payments WHERE event_published=false AND status IN ('completed','failed') ORDER BY created_at LIMIT 100",
      )
    ).rows;
    for (const row of rows) {
      try {
        await this.publish(row);
        this.recovered.inc();
      } catch (e) {
        this.log.error(e);
      }
    }
  }
}
