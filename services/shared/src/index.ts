import "reflect-metadata";
import {
  Inject,
  Injectable,
  OnApplicationShutdown,
  OnModuleInit,
  HttpException,
  Catch,
  ArgumentsHost,
  ExceptionFilter,
  Module,
  Controller,
  Get,
  Res,
  Logger,
} from "@nestjs/common";
import { NestFactory } from "@nestjs/core";
import { Pool, PoolClient, types as pgTypes } from "pg";
import Redis from "ioredis";
import { Kafka } from "kafkajs";
import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import express, { Request, Response, NextFunction } from "express";
import JSONbig from "json-bigint";
import {
  Registry,
  Counter,
  Histogram,
  Gauge,
  collectDefaultMetrics,
} from "prom-client";
export { ulid } from "ulid";
export { PoolClient } from "pg";
export { Kafka } from "kafkajs";
export const json = JSONbig({
  useNativeBigInt: true,
  protoAction: "error",
  constructorAction: "error",
});
// Keep JSONB metadata and stored responses as precise as int8 columns.
pgTypes.setTypeParser(114, (raw) => json.parse(raw));
pgTypes.setTypeParser(3802, (raw) => json.parse(raw));
export const sha256 = (s: string | Buffer) =>
  createHash("sha256").update(s).digest("hex");
export const hmac = (s: string | Buffer, secret = eventSecret()) =>
  createHmac("sha256", secret).update(s).digest("hex");
export const eventSecret = () =>
  process.env.EVENT_SIGNING_SECRET || process.env.INTERNAL_AUTH_SECRET || "";
export const topic = () => process.env.KAFKA_TOPIC_PAYMENTS || "payments";
export function equal(a: string, b: string) {
  const x = Buffer.from(a),
    y = Buffer.from(b);
  return x.length === y.length && timingSafeEqual(x, y);
}
export function fail(status: number, code: string, message: string): never {
  throw new HttpException({ error: { code, message } }, status);
}
export const invalid = (message: string): never =>
  fail(400, "validation_error", message);
export function object(value: unknown, allowed: string[]): Record<string, any> {
  if (!value || typeof value !== "object" || Array.isArray(value))
    invalid("request body is invalid");
  for (const key of Object.keys(value as object))
    if (!allowed.includes(key)) invalid(`unknown field "${key}"`);
  return value as Record<string, any>;
}
export function text(value: unknown, name: string): string {
  if (typeof value !== "string" || !value.trim())
    invalid(`${name} is required`);
  return (value as string).trim();
}
export function email(value: unknown, name: string) {
  const s = text(value, name);
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(s))
    invalid(`${name} must be a valid email address`);
  return s;
}
export function integer(value: unknown): bigint {
  if (
    typeof value !== "bigint" &&
    (typeof value !== "number" || !Number.isSafeInteger(value))
  )
    invalid("amount must be a valid integer");
  const n = BigInt(value as number | bigint);
  if (n <= 0n || n > 9223372036854775807n)
    invalid("amount must be a positive 64-bit integer");
  return n;
}
export function merchant(req: Request) {
  return text(req.header("x-merchant-id"), "x-merchant-id header");
}
export function positive(value: unknown, fallback: number, name: string) {
  if (value === undefined || (typeof value === "string" && !value.trim()))
    return fallback;
  if (typeof value === "string") value = value.trim();
  if (
    typeof value !== "string" ||
    !/^\+?\d+$/.test(value) ||
    !Number.isSafeInteger(Number(value)) ||
    Number(value) < 1
  )
    invalid(`${name} must be a positive integer`);
  return Number(value);
}
export function kafka() {
  return new Kafka({
    clientId: process.env.OTEL_SERVICE_NAME || "nodepay",
    brokers: (process.env.KAFKA_BROKERS || "kafka:9092")
      .split(",")
      .map((x) => x.trim()),
  });
}
@Injectable()
export class Database implements OnApplicationShutdown {
  readonly pool = new Pool(
    process.env.DATABASE_URL
      ? { connectionString: process.env.DATABASE_URL }
      : {
          host: process.env.DB_HOST,
          port: Number(process.env.DB_PORT || 5432),
          user: process.env.DB_USER,
          password: process.env.DB_PASSWORD,
          database: process.env.DB_NAME,
          ssl:
            process.env.DB_SSLMODE === "disable"
              ? false
              : { rejectUnauthorized: true },
          max: 20,
        },
  );
  query(sql: string, values: any[] = []) {
    return this.pool.query(sql, values);
  }
  async transaction<T>(work: (tx: PoolClient) => Promise<T>): Promise<T> {
    const tx = await this.pool.connect();
    try {
      await tx.query("BEGIN");
      const result = await work(tx);
      await tx.query("COMMIT");
      return result;
    } catch (e) {
      await tx.query("ROLLBACK");
      throw e;
    } finally {
      tx.release();
    }
  }
  async onApplicationShutdown() {
    await this.pool.end();
  }
}
@Injectable()
export class Cache implements OnModuleInit, OnApplicationShutdown {
  readonly client = new Redis({
    host: process.env.REDIS_HOST || "localhost",
    port: Number(process.env.REDIS_PORT || 6379),
    password: process.env.REDIS_PASSWORD || undefined,
    db: Number(process.env.REDIS_DB || 0),
    lazyConnect: true,
    maxRetriesPerRequest: 1,
  });
  async onModuleInit() {
    await this.client.connect();
  }
  async onApplicationShutdown() {
    this.client.disconnect();
  }
  async get(key: string) {
    try {
      return await this.client.get(key);
    } catch {
      return null;
    }
  }
  async set(key: string, value: string, ms: number) {
    try {
      await this.client.set(key, value, "PX", Math.max(1, Math.floor(ms)));
    } catch {
      /* Durable database remains authoritative. */
    }
  }
  async delete(key: string) {
    try {
      await this.client.del(key);
    } catch {
      /* Short validation TTL bounds stale entries. */
    }
  }
}
@Injectable()
export class Metrics {
  readonly registry = new Registry();
  readonly requests = new Counter({
    name: "http_requests_total",
    help: "Total HTTP requests",
    labelNames: ["method", "path", "status"],
    registers: [this.registry],
  });
  readonly duration = new Histogram({
    name: "http_request_duration_seconds",
    help: "HTTP duration",
    labelNames: ["method", "path"],
    registers: [this.registry],
  });
  counter(name: string, labels: string[] = []) {
    return new Counter({
      name: `payment_reference_${name}`,
      help: name.replaceAll("_", " "),
      labelNames: labels,
      registers: [this.registry],
    });
  }
  histogram(name: string) {
    return new Histogram({
      name: `payment_reference_${name}`,
      help: name.replaceAll("_", " "),
      registers: [this.registry],
    });
  }
  gauge(name: string, labels: string[]) {
    return new Gauge({
      name: `payment_reference_${name}`,
      help: name.replaceAll("_", " "),
      labelNames: labels,
      registers: [this.registry],
    });
  }
  constructor() {
    collectDefaultMetrics({ register: this.registry });
  }
}
@Injectable()
class TelemetryLifecycle implements OnApplicationShutdown {
  async onApplicationShutdown() {
    await (await import("./telemetry")).telemetry?.shutdown();
  }
}
@Controller()
class HealthController {
  constructor(@Inject(Metrics) private readonly metrics: Metrics) {}
  @Get("health") health() {
    return { status: "ok" };
  }
  @Get("metrics") async metricsEndpoint(@Res() res: Response) {
    res
      .type(this.metrics.registry.contentType)
      .send(await this.metrics.registry.metrics());
  }
}
@Module({
  controllers: [HealthController],
  providers: [Database, Metrics, TelemetryLifecycle],
  exports: [Database, Metrics],
})
export class InfrastructureModule {}
@Catch()
class Errors implements ExceptionFilter {
  catch(error: any, host: ArgumentsHost) {
    const res = host.switchToHttp().getResponse<Response>(),
      req = host.switchToHttp().getRequest<Request>();
    const status =
      error instanceof HttpException
        ? error.getStatus()
        : error?.type === "entity.too.large"
          ? 413
          : 500;
    const body: any =
      error instanceof HttpException
        ? error.getResponse()
        : {
            error: { code: "internal_error", message: "internal server error" },
          };
    if (status >= 500)
      Logger.error(error instanceof Error ? error.stack : String(error));
    const detail =
      body.error && typeof body.error === "object"
        ? body.error
        : {
            code:
              status === 404
                ? "not_found"
                : status === 400
                  ? "validation_error"
                  : "internal_error",
            message:
              typeof body === "string"
                ? body
                : body.message || "request failed",
          };
    res.status(status).json({
      error: {
        ...detail,
        request_id: req.header("x-request-id") || undefined,
        timestamp: new Date().toISOString(),
      },
    });
  }
}
export function internalAuth(
  req: Request & { rawBody?: Buffer },
  _res: Response,
  next: NextFunction,
) {
  if (["/health", "/metrics"].includes(req.path)) return next();
  const header = (name: string) => (req.header(name) || "").trim();
  const timestamp = header("x-internal-timestamp"),
    secret = process.env.INTERNAL_AUTH_SECRET?.trim();
  const hash = sha256(req.rawBody || Buffer.alloc(0));
  const canonical = [
    req.method.toUpperCase(),
    req.originalUrl,
    timestamp,
    header("x-request-id"),
    header("x-merchant-id"),
    hash,
  ].join("\n");
  if (
    !secret ||
    !/^-?\d+$/.test(timestamp) ||
    Math.abs(Date.now() / 1000 - Number(timestamp)) >= 300 ||
    !equal(header("x-internal-body-sha256"), hash) ||
    !equal(header("x-internal-signature"), hmac(canonical, secret))
  ) {
    return next(
      new HttpException(
        {
          error: {
            code: "invalid_internal_signature",
            message: "Internal authentication failed",
          },
        },
        401,
      ),
    );
  }
  next();
}
export function validateConfig(service: string) {
  const required = ["INTERNAL_AUTH_SECRET"];
  if (!process.env.DATABASE_URL)
    required.push(
      "DB_HOST",
      "DB_PORT",
      "DB_USER",
      "DB_PASSWORD",
      "DB_NAME",
      "DB_SSLMODE",
    );
  if (service === "payment") required.push("BANK_MOCK_URL");
  const missing = required.filter((key) => !process.env[key]?.trim());
  if (missing.length)
    throw new Error(`missing required config: ${missing.join(", ")}`);
  if (
    [
      process.env.APP_ENV,
      process.env.ENVIRONMENT,
      process.env.NODE_ENV,
    ].includes("production")
  ) {
    for (const [key, value] of [
      ["INTERNAL_AUTH_SECRET", process.env.INTERNAL_AUTH_SECRET],
      ...(service === "auth" ? [] : [["EVENT_SIGNING_SECRET", eventSecret()]]),
    ]) {
      if (!value || value.trim().length < 32)
        throw new Error(`${key} must be at least 32 characters in production`);
    }
  }
}
export async function bootstrap(module: any, service: string, port: number) {
  validateConfig(service);
  const app = await NestFactory.create(module, { bodyParser: false });
  const metrics = app.get(Metrics);
  app.use((req: Request, res: Response, next: NextFunction) => {
    // Preserve Go's numeric JSON contract without converting int64 values to Number.
    res.json = function (body: any) {
      this.type("application/json");
      return this.send(json.stringify(body));
    };
    const end = metrics.duration.startTimer();
    res.on("finish", () => {
      const path = req.route?.path || "unmatched";
      metrics.requests.inc({
        method: req.method,
        path,
        status: String(res.statusCode),
      });
      end({ method: req.method, path });
      Logger.log(
        JSON.stringify({
          service,
          method: req.method,
          path,
          status: res.statusCode,
          request_id: req.header("x-request-id"),
        }),
      );
    });
    next();
  });
  app.use(express.raw({ type: () => true, limit: "1mb" }));
  app.use(
    (
      req: Request & { rawBody?: Buffer },
      res: Response,
      next: NextFunction,
    ) => {
      req.rawBody = Buffer.isBuffer(req.body) ? req.body : Buffer.alloc(0);
      internalAuth(req, res, (err?: any) => {
        if (err) return next(err);
        try {
          req.body = req.rawBody!.length
            ? json.parse(req.rawBody!.toString("utf8"))
            : undefined;
          next();
        } catch {
          next(
            new HttpException(
              {
                error: {
                  code: "validation_error",
                  message: "request body contains malformed JSON",
                },
              },
              400,
            ),
          );
        }
      });
    },
  );
  // Express middleware errors must be rendered here, before Nest's exception layer.
  app.use((err: any, req: Request, res: Response, _next: NextFunction) => {
    const status =
      err instanceof HttpException
        ? err.getStatus()
        : err.type === "entity.too.large"
          ? 413
          : 400;
    const payload: any =
      err instanceof HttpException
        ? err.getResponse()
        : {
            error: {
              code: "validation_error",
              message: "request body must be 1MB or smaller",
            },
          };
    res.status(status).json(payload);
  });
  app.useGlobalFilters(new Errors());
  app.enableShutdownHooks();
  await app.get(Database).query("SELECT 1");
  await app.listen(
    Number(process.env.APP_PORT || process.env.PORT || port),
    "0.0.0.0",
  );
  return app;
}
