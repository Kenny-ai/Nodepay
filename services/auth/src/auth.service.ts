import { Inject, Injectable, Logger } from "@nestjs/common";
import { randomBytes } from "node:crypto";
import {
  Cache,
  Database,
  fail,
  sha256,
  text,
  email,
  object,
  invalid,
  ulid,
  json,
} from "@nodepay/shared";
const scopes = new Set([
  "admin",
  "auth:write",
  "full",
  "ledger:read",
  "ledger:write",
  "payments:read",
  "payments:write",
  "webhooks:read",
  "webhooks:write",
]);
export function normalizeScope(value: unknown): string {
  if (value == null || value === "") return "full";
  if (typeof value !== "string") invalid("invalid scope");
  const parts = (value as string)
    .toLowerCase()
    .split(/[\s,]+/)
    .filter(Boolean);
  for (const part of parts) if (!scopes.has(part)) invalid("invalid scope");
  return !parts.length || parts.includes("full")
    ? "full"
    : [...new Set(parts)].sort().join(" ");
}
@Injectable()
export class AuthService {
  constructor(
    @Inject(Database) private readonly db: Database,
    @Inject(Cache) private readonly cache: Cache,
  ) {}
  async create(value: unknown) {
    const input = object(value, [
      "merchant_name",
      "merchant_email",
      "scope",
      "expires_at",
    ]);
    const name = text(input.merchant_name, "merchant_name"),
      address = email(input.merchant_email, "merchant_email");
    const scope = normalizeScope(input.scope);
    const expires =
      input.expires_at == null
        ? new Date(Date.now() + 365 * 86400000)
        : new Date(text(input.expires_at, "expires_at"));
    if (!Number.isFinite(expires.getTime()) || expires.getTime() <= Date.now())
      invalid("expires_at must be in the future");
    const key =
      "pk_live_" +
      randomBytes(32)
        .toString("base64")
        .replaceAll("+", "-")
        .replaceAll("/", "_");
    const merchant = ulid();
    await this.db.transaction(async (tx) => {
      await tx.query("INSERT INTO merchants(id,name,email) VALUES($1,$2,$3)", [
        merchant,
        name,
        address,
      ]);
      await tx.query(
        "INSERT INTO api_keys(id,merchant_id,key_hash,key_prefix,scope,expires_at) VALUES($1,$2,$3,$4,$5,$6)",
        [ulid(), merchant, sha256(key), "pk_live_", scope, expires],
      );
    });
    return {
      message: "key created successfully",
      api_key: key,
      created_at: new Date(),
    };
  }
  async validate(value: unknown) {
    const input = object(value, ["api_key"]),
      hash = sha256(text(input.api_key, "api_key")),
      cacheKey = `keyhash:${hash}`;
    // Check revocation before the cache so cache invalidation failure cannot authorize a revoked key.
    if (
      (
        await this.db.query("SELECT 1 FROM revoked_keys WHERE key_hash=$1", [
          hash,
        ])
      ).rowCount
    )
      fail(403, "key_revoked", "the provided API key has been revoked");
    const cached = await this.cache.get(cacheKey);
    if (cached) {
      try {
        const c = json.parse(cached);
        if (c.merchant_id)
          return {
            MerchantID: c.merchant_id,
            Scope: c.scope || "full",
            Valid: true,
          };
      } catch {
        /* Fall through to database. */
      }
    }
    const key = (
      await this.db.query(
        "SELECT * FROM api_keys WHERE key_hash=$1 AND is_active=true AND expires_at>NOW()",
        [hash],
      )
    ).rows[0];
    if (!key) fail(401, "invalid_key", "the provided API key is invalid");
    await this.cache.set(
      cacheKey,
      json.stringify({ merchant_id: key.merchant_id, scope: key.scope }),
      Math.min(30000, new Date(key.expires_at).getTime() - Date.now()),
    );
    void this.db
      .query("UPDATE api_keys SET last_used_at=NOW() WHERE id=$1", [key.id])
      .catch(() =>
        Logger.warn(
          "Failed to update API key last-used timestamp",
          AuthService.name,
        ),
      );
    return {
      MerchantID: key.merchant_id,
      Scope: key.scope || "full",
      Valid: true,
    };
  }
  async revoke(id: string, value: unknown) {
    const reason = text(object(value, ["reason"]).reason, "reason");
    const hash = await this.db.transaction(async (tx) => {
      const key = (
        await tx.query("SELECT key_hash FROM api_keys WHERE id=$1 FOR UPDATE", [
          id,
        ])
      ).rows[0];
      if (!key) fail(404, "not_found", "the specified key was not found");
      await tx.query("UPDATE api_keys SET is_active=false WHERE id=$1", [id]);
      await tx.query(
        "INSERT INTO revoked_keys(key_hash,reason) VALUES($1,$2) ON CONFLICT(key_hash) DO UPDATE SET reason=EXCLUDED.reason",
        [key.key_hash, reason],
      );
      return key.key_hash;
    });
    await this.cache.delete(`keyhash:${hash}`);
    return { message: "key revoked successfully", revoked_at: new Date() };
  }
}
