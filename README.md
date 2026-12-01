# Nodepay - Payment Microservices Reference Platform

**Reliable payment orchestration, event-driven accounting, and merchant webhooks in one production-style microservices stack.**

Nodepay is a payment microservices reference platform built entirely with TypeScript and NestJS on Node.js 24. It uses PostgreSQL for durable storage, Redis for caching and queues, and Kafka for payment events. It models the core backend concerns behind a PSP or internal payment gateway: merchant authentication, payment creation, provider authorization, immutable ledger updates, signed event distribution, webhook delivery, and recovery workflows.

## Table of Contents

1. [Platform Vision](#platform-vision)
2. [What This Codebase Does](#what-this-codebase-does)
3. [Architecture](#architecture)
4. [Core Payment Flow](#core-payment-flow)
5. [Service Breakdown](#service-breakdown)
6. [Key Capabilities](#key-capabilities)
7. [Technology Stack](#technology-stack)
8. [Repository Structure](#repository-structure)
9. [Quick Start](#quick-start)
10. [API Surface](#api-surface)
11. [Observability and Operations](#observability-and-operations)
12. [Testing and CI](#testing-and-ci)
13. [Production Notes](#production-notes)

## Platform Vision

Nodepay demonstrates how to structure a payment backend as a set of focused, independently deployable services instead of one large application. The platform is designed to show how merchant-facing APIs, internal trust boundaries, asynchronous eventing, ledger integrity, idempotent payment handling, and webhook fan-out can work together in a realistic system.

This repository is especially useful for teams building:

- Payment gateways and internal commerce platforms
- Event-driven fintech systems
- Merchant API products with scoped credentials
- Accounting-aware payment pipelines
- Webhook-heavy integrations that need retries, signing, and dead-letter handling

## What This Codebase Does

At a high level, the platform accepts authenticated merchant API traffic through a gateway, validates scoped API keys, creates payments with strict idempotency protections, simulates bank authorization, emits signed payment events to Kafka, updates a ledger for successful payments, and pushes merchant-specific webhooks through a retryable delivery pipeline.

The current implementation includes:

- Merchant API key issuance, validation, caching, expiration, and revocation
- Gateway-level auth enforcement, request signing, and route-aware scope checks
- Payment creation with idempotency locks and persisted replayable responses
- Simulated bank authorization with realistic decline behavior
- Signed Kafka event publication for payment lifecycle events
- Double-entry-style journal creation and merchant balance materialization
- Merchant webhook endpoint management with encrypted secrets at rest
- Retryable webhook delivery with HMAC signatures and dead-letter capture
- Recovery jobs for unpublished payment events
- Prometheus metrics, Jaeger tracing, Grafana dashboards, and load testing

## Architecture

All six application services use NestJS. Auth, payment, and ledger replace the
previous Go/Gin implementations; no Go toolchain is required. Their shared
`@nodepay/shared` workspace provides database access, Redis helpers, request
signatures, error responses, metrics, tracing, and precise JSON serialization.

```mermaid
flowchart LR
    Client[Merchant client] --> Gateway[API gateway]
    Gateway --> Auth[Auth service]
    Gateway --> Payment[Payment service]
    Gateway --> Ledger[Ledger service]
    Gateway --> Webhook[Webhook service]
    Payment --> Bank[Mock bank]
    Payment --> Kafka[Kafka]
    Kafka --> Ledger
    Kafka --> Webhook
    Auth --> PG[(PostgreSQL)]
    Payment --> PG
    Ledger --> PG
    Webhook --> PG
    Auth --> Redis[(Redis)]
    Payment --> Redis
    Webhook --> Redis
```

The application services retain separate deployment and service boundaries:

### 1. Gateway (`NestJS`)

The single ingress point for merchant traffic.

- Validates bearer API keys against the auth service
- Enforces route-specific scopes such as `payments:write` and `webhooks:read`
- Adds merchant context to downstream requests
- Signs internal service-to-service calls
- Exposes health and Prometheus metrics endpoints

### 2. Auth Service (`TypeScript + NestJS`)

The merchant credential authority for the platform.

- Creates merchants and issues API keys
- Stores only hashed API key material
- Supports scoped keys, expiry, revocation, and last-used tracking
- Caches validation results in Redis
- Exposes an internal validation API used by the gateway

### 3. Payment Service (`TypeScript + NestJS`)

The payment orchestration engine.

- Accepts merchant payment creation requests
- Enforces idempotency with Redis locks plus durable idempotency records
- Persists payment state in Postgres
- Calls the mock bank provider for authorization
- Publishes signed `payment.succeeded` and `payment.failed` events to Kafka
- Runs a recovery worker that republishes missed events

### 4. Ledger Service (`TypeScript + NestJS`)

The accounting and balance subsystem.

- Consumes payment events from Kafka
- Validates event signatures before processing
- Creates debit and credit journal entries for successful payments
- Maintains merchant materialized balances
- Deduplicates by event ID and payment under a database transaction lock
- Retries failed postings before committing Kafka offsets
- Exposes balance and verification endpoints

### 5. Webhook Service (`NestJS + BullMQ + Prisma`)

The outbound event delivery plane for merchants.

- Lets merchants register webhook endpoints per event type
- Encrypts webhook secrets at rest
- Verifies Kafka event signatures before fan-out
- Queues webhook deliveries for reliable async dispatch
- Retries failed deliveries with backoff
- Stores dead-letter events for manual replay and inspection
- Rejects unsafe destinations such as private/internal targets

### 6. Bank Mock (`NestJS`)

The demonstration provider boundary.

- Simulates payment authorization responses
- Intentionally declines a portion of requests
- Lets the stack exercise provider success, failure, retries, and observability without real banking dependencies

## Core Payment Flow

1. A merchant sends a request to the gateway with a bearer API key.
2. The gateway validates the key with the auth service and checks the required scope.
3. The payment service receives the request with merchant context and enforces idempotency.
4. The payment service stores the payment in `processing` state and calls the bank mock.
5. The bank response marks the payment as `completed` or `failed`.
6. The payment service publishes a signed Kafka event for the outcome.
7. The ledger service consumes `payment.succeeded` events and creates journal entries plus pending balance updates.
8. The webhook service consumes signed events, finds subscribed endpoints, and schedules outbound deliveries.
9. Failed webhook attempts are retried and eventually dead-lettered if exhausted.
10. A recovery loop republishes any payment event that was persisted but not successfully emitted.

## Service Breakdown

| Service      | Container port | Default host access | Primary responsibility                          |
| ------------ | -------------: | ------------------- | ----------------------------------------------- |
| `gateway`    |         `3000` | `localhost:3000`    | Merchant API gateway and auth enforcement       |
| `auth`       |         `4001` | `localhost:4001`    | Merchant creation and API key management        |
| `payment`    |         `4002` | `localhost:4002`    | Payment orchestration and event publication     |
| `ledger`     |         `4003` | `localhost:4003`    | Journal entries, balances, and event processing |
| `webhook`    |         `4004` | `localhost:4004`    | Webhook management and delivery                 |
| `bank-mock`  |         `5001` | `localhost:5001`    | Simulated provider authorization                |
| `postgres`   |         `5432` | `127.0.0.1:5433`    | Durable application storage                     |
| `redis`      |         `6379` | Docker network only | Caches, locks, and queues                       |
| `kafka`      |         `9092` | Docker network only | Payment event transport                         |
| `prometheus` |         `9090` | `localhost:9090`    | Metrics collection                              |
| `grafana`    |         `3000` | `127.0.0.1:3001`    | Dashboards and monitoring                       |

## Key Capabilities

### Payments

- Merchant-scoped payment creation and retrieval
- Idempotent `POST /payments` behavior across retries
- Durable response replay via stored idempotency records
- Support for successful and declined authorization flows
- Event publication decoupled from synchronous request handling

### Identity and Access

- Merchant creation with generated API keys
- SHA-256 hashed key storage
- Scope-aware auth for `auth`, `payments`, `ledger`, and `webhooks`
- Key expiration and revocation workflows
- Redis-backed validation caching for lower latency

### Ledger Integrity

- Signed event verification before accounting writes
- Processed-event tracking to prevent duplicate ledger mutations
- Separate journal and materialized balance models
- Balance verification endpoint to compare derived and stored states

### Webhooks

- Merchant endpoint CRUD
- Secret generation and encryption
- Event-type subscription filtering
- HMAC-signed outbound delivery
- Retry queue, dead-letter capture, and manual retry endpoint
- URL safety controls to reduce SSRF risk

### Operations

- OpenTelemetry tracing across services
- Prometheus metrics for request, Kafka, payment, and webhook behavior
- Grafana dashboards for service health, payment flow, Kafka, webhooks, and k6 load tests
- Docker Compose overlays for development, production-style runs, and load testing

## Technology Stack

### Application Services

All service containers and CI jobs use Node.js 24.

- **Gateway:** NestJS 11, Axios, Prometheus, OpenTelemetry
- **Auth:** TypeScript, NestJS 11, node-postgres, Redis
- **Payment:** TypeScript, NestJS 11, node-postgres, Redis, KafkaJS
- **Ledger:** TypeScript, NestJS 11, node-postgres, KafkaJS
- **Webhook:** NestJS 11, Prisma, BullMQ, Redis, KafkaJS
- **Bank Mock:** NestJS 11

### Infrastructure

- **PostgreSQL 15** for durable storage
- **Redis 7** for cache, locking, and queues
- **Kafka** for asynchronous event transport
- **Jaeger** for distributed tracing
- **Prometheus + Grafana** for metrics and dashboards
- **Docker Compose** for local orchestration
- **k6** for smoke, spike, soak, and stress testing

## Repository Structure

```text
Nodepay/
├── services/
│   ├── shared/         # Common database, security, metrics, and tracing helpers
│   ├── gateway/        # NestJS API gateway
│   ├── auth/           # NestJS auth and key management service
│   ├── payment/        # NestJS payment orchestration service
│   ├── ledger/         # NestJS ledger and balance service
│   ├── webhook/        # NestJS webhook management + delivery service
│   └── bank-mock/      # Mock payment provider
├── infrastructure/
│   ├── postgres/       # DB bootstrap SQL
│   ├── prometheus/     # Prometheus config and alerts
│   └── grafana/        # Provisioned dashboards and datasources
├── test/               # PostgreSQL integration and full-stack Node tests
├── package.json        # npm workspaces for shared, auth, payment, and ledger
├── package-lock.json
├── tsconfig.json       # Shared TypeScript compiler settings
├── load-tests/         # k6 scenarios and documentation
├── postman/            # Postman collection for local API exploration
├── docker-compose.yml
├── docker-compose.prod.yml
├── docker-compose.loadtest.yml
└── .github/workflows/  # CI, test, and security automation
```

## Quick Start

### Prerequisites

- Docker and Docker Compose
- Node.js 24 and npm for running workspace builds and tests on the host

### 1. Configure local environment

```bash
test -f .env || cp .env.example .env
```

The local database defaults to `nodepay`, with role `nodepay`, inside the
`nodepay-local` Compose project. Its volume is separate from the previous
`payment-microservices-reference` project, so existing data is preserved. Redis
and Kafka are also isolated to avoid replaying old payment events into the new database.

Set `DB_NAME`, `DB_USER`, and `DB_PASSWORD` in your ignored `.env` before the
first start. PostgreSQL is available from your computer at `127.0.0.1:5433`
(change `DB_LOCAL_PORT` if needed). Containers use `postgres:5432`. In DBeaver,
choose PostgreSQL, enter those host/port/database values, and use the credentials
from `.env`. The password is never committed.

```bash
docker compose up -d --wait postgres
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

The bootstrap SQL creates backend tables on the first initialization of the
new volume. The webhook entrypoint applies its Prisma migrations. Changing
credentials in `.env` after initialization does not alter an existing role or database.
`docker compose down` preserves data; adding `-v` deletes the project volumes.

### 2. Start the stack

```bash
# Application services and their PostgreSQL, Redis, and Kafka dependencies.
docker compose up -d --build --wait gateway

# Include monitoring and the remaining infrastructure services.
docker compose up -d --build --wait
```

The auth, payment, and ledger Dockerfiles build from the repository root so the
shared workspace and workspace-local dependencies are included. The other three
services retain their own build contexts. Development containers watch service
source files; rebuild the migrated images after changing shared helpers or dependencies.

```bash
docker compose build auth payment ledger
docker compose up -d --renew-anon-volumes --wait auth payment ledger
```

### 3. Verify core services

- Gateway: `http://localhost:3000/health`
- Auth: `http://localhost:4001/health`
- Payment: `http://localhost:4002/health`
- Ledger: `http://localhost:4003/health`
- Webhook: `http://localhost:4004/health`
- Bank mock: `http://localhost:5001/`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3001`

### 4. Provision a merchant API key

API key creation is modeled as an administrative capability exposed by the auth service inside the trusted internal boundary. In practice, teams usually automate this through an admin tool, internal service, or the included Postman collection during local testing.

### 5. Create a payment

Call the gateway `POST /v1/payments` endpoint with:

- `Authorization: Bearer <api_key>`
- `Idempotency-Key: <unique_key>`

The payment service will persist the request, authorize against the bank mock, and publish the resulting event stream.

## API Surface

The gateway fronts the platform and exposes merchant-facing routes under `/v1`.

### Auth

- `POST /v1/auth/keys`
- `POST /v1/auth/keys/:id/revoke`

### Payments

- `POST /v1/payments`
- `GET /v1/payments`
- `GET /v1/payments/:id`

### Ledger

- `GET /v1/balance`
- `GET /v1/balance/verify`
- `POST /v1/transactions/payment-succeeded`

### Webhooks

- `POST /v1/webhooks/endpoints`
- `GET /v1/webhooks/endpoints`
- `PUT /v1/webhooks/endpoints/:id`
- `DELETE /v1/webhooks/endpoints/:id`
- `GET /v1/webhooks/deliveries`
- `GET /v1/webhooks/deliveries/dead-letter`
- `POST /v1/webhooks/deliveries/:id/retry`

## Observability and Operations

This repository is built like an operations-aware platform, not just an API demo.

- Gateway, auth, payment, ledger, and webhook expose `/health`; the bank mock health check uses `/`
- Prometheus metrics are available across the stack
- Jaeger receives OpenTelemetry traces from all Node.js services
- Grafana dashboards are provisioned for payment flow, service health, Kafka health, webhook health, and k6 load testing
- The payment service includes an event recovery loop for unpublished events
- The webhook service exposes delivery history and dead-letter retry operations

## Testing and CI

The repository includes unit, integration, and end-to-end coverage across services, plus security checks in CI.

- Gateway, webhook, and bank mock use Jest
- Auth, payment, ledger, and shared helpers use TypeScript and the Node test runner
- Prisma client generation is part of webhook CI
- `npm audit` checks production dependencies in the GitHub Actions pipeline
- Repository hygiene checks prevent committed local env files
- Load testing is supported through the bundled `k6` setup

The root npm workspace contains `shared`, `auth`, `payment`, and `ledger`:

```bash
npm ci
npm run build
npm test
```

`npm test` builds those workspaces and runs their unit tests. PostgreSQL integration
tests require `TEST_DATABASE_URL`; each run creates and removes a disposable schema
within that database. The test role needs permission to create schemas. Supply the
connection string using your local database credentials, with any special characters
in the username and password URL-encoded:

```bash
TEST_DATABASE_URL='postgres://user:password@127.0.0.1:5433/nodepay?sslmode=disable' npm run test:integration
```

The integration suite covers concurrent idempotency, key revocation and expiration,
ledger event replay, transaction rollback, exact int64 values in columns and JSONB
metadata, event recovery, and signed HTTP requests.

With the application stack running, test the complete payment flow:

```bash
npm run test:e2e
```

This suite reads `.env` for internal request signing, provisions a test merchant,
creates simulated payments, checks response replay and tenant isolation, waits for
Kafka ledger postings, and verifies gateway access. It creates test records in the
running database. Override its default URLs with `TEST_AUTH_URL`, `TEST_PAYMENT_URL`,
`TEST_LEDGER_URL`, and `TEST_GATEWAY_URL` when needed.

Gateway, webhook, and bank mock retain separate npm packages and Jest suites:

```bash
docker compose exec gateway npm test -- --runInBand
docker compose exec webhook npm test -- --runInBand
docker compose exec bank-mock npm test -- --runInBand
```

CI runs workspace unit tests, PostgreSQL integration tests, dependency audits,
Compose validation, development and production image builds, and a full-stack
end-to-end deployment gate. Build a migrated production image from the repository root:

```bash
docker build -f services/auth/Dockerfile --target prod -t nodepay-auth .
```

### Migration behavior

HTTP routes, internal HMAC authentication, Go response field casing, existing
PostgreSQL table names, and Redis key formats are retained. SQL is parameterized;
ledger postings and payment/idempotency record updates use transactions.
No schema reset or data copy is required for an existing database.

Amounts are handled as `bigint` internally and serialized as exact JSON numeric
literals. PostgreSQL JSON/JSONB parsing also preserves large integers in metadata. Direct backend clients must parse large integers without rounding.
The existing gateway and webhook JSON handling still uses JavaScript numbers;
use safe integer amounts through those services until their wire handling is upgraded.

Concurrent requests for a payment still in `processing` receive HTTP 409. A
completed or failed payment replays its stored result. Database uniqueness
prevents another bank authorization even if Redis is unavailable. Payment keys
remain reserved after the 24-hour cache TTL, as in the existing database schema.
An interrupted bank call that leaves a payment in `processing` requires provider
reconciliation; the event recovery worker only republishes final states.

Publication retries use the payment ID as a stable event ID. The ledger also
deduplicates by payment under a transaction lock, including historical events
with different event IDs. Kafka posting failures retry the current offset before
committing it. Invalid signatures and invalid events are discarded and logged.
Both successful and failed final payment states are eligible for event recovery.
The ledger retries transient topic-metadata errors while a fresh Kafka broker
initializes its topics.

Run the full local stack and then use the load-test overlay when you want gateway-level performance validation:

```bash
docker compose -f docker-compose.yml -f docker-compose.loadtest.yml up -d --build
```

## Production Notes

This codebase is a strong reference platform for payment systems, but it is still intentionally demo-friendly in a few places:

- The bank integration is a mock service, not a live acquirer
- Currency handling is currently centered on `NGN`
- The default compose setup is optimized for local development and teaching
- Production secrets, network policy, and infrastructure hardening should be handled outside the repository defaults

For production-style runs, use the stricter environment contract in
`docker-compose.prod.yml`, which requires explicit credentials and secrets:

```bash
test -f .env.prod || cp .env.prod.example .env.prod
# Fill in the required values before starting the production project.
docker compose --env-file .env.prod -f docker-compose.prod.yml up -d --build --wait
```

The production Compose project defaults to `nodepay-prod` and uses its own
PostgreSQL volume. It does not reuse the development database. Migrated service
images run compiled JavaScript as the `node` user and include both hoisted and
workspace-local production dependencies.

## Why This Repo Stands Out

Unlike many payment demos that stop at a single API endpoint, Nodepay models the downstream systems that make payment platforms trustworthy in practice:

- Idempotency that survives retries
- Event signatures across service boundaries
- Ledger-aware processing rather than status-only persistence
- Merchant-scoped webhook delivery with retries and dead letters
- Real observability, CI, and load testing built into the repository

It is best understood as a professional reference architecture for backend payments infrastructure.
