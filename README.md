# Production n8n + TypeScript Lead Qualification & CRM Worker

![Node >=24](https://img.shields.io/badge/node-%3E%3D24-339933)
![TypeScript](https://img.shields.io/badge/TypeScript-strict-3178C6)
![Storage](https://img.shields.io/badge/SQLite-WAL%20ACID-003B57)
![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)

A reference implementation pairing an importable `n8n` workflow ([`workflow.json`](./workflow.json)) with a hardened, zero-bloat TypeScript worker built on Node 24's native SQLite (`node:sqlite` in WAL mode), strict `zod` validation, Gemini Interactions structured scoring, and HubSpot CRM v3 batch upsert.

Most `Webhook -> LLM -> CRM` demos fail under real production traffic: concurrent webhook bursts create duplicate CRM contacts, a Slack 503 retries HubSpot writes, unvalidated LLM calls hang or obey prompt injections, and `400`/`409` responses crash n8n branches. This worker solves every one of those failure modes with verifiable chaos tests.

## Architecture

```mermaid
flowchart LR
    A["Inbound Form / LinkedIn Webhook"] --> B["n8n Webhook Trigger"]
    B --> C["Normalize & Pass X-Idempotency-Key"]
    C -- "Header Auth + X-Notification-Mode: n8n" --> D["TS Worker: POST /webhooks/leads"]
    D --> E{"HMAC / Secret Auth + 64 KiB Cap + Zod"}
    E -- "Invalid" --> F["400 / 401 / 413 JSON"]
    E -- "Valid" --> G{"SQLite WAL BEGIN IMMEDIATE Lock"}
    G -- "Payload Mismatch" --> H["409 Conflict"]
    G -- "In-Flight Lease" --> I["429 Retry-After: 2"]
    G -- "Cached Hit" --> J["200 Duplicate (No Re-bill)"]
    G -- "Lock Acquired" --> K["Enrichment + Gemini Interactions (store:false, 6s timeout)"]
    K --> L["HubSpot CRM v3 Batch Upsert (Jittered Retries + Retry-After)"]
    L -- "CRM Synced" --> M["200 Processed -> Decoupled Slack / n8n #hot-leads"]
    L -- "4xx / Exhausted 5xx" --> N["ACID SQLite DLQ -> 202 Accepted -> n8n #ops-dlq-alerts"]
    N --> O["Admin POST /dlq/replay (Leased Recovery + Idempotency Sync)"]
```

## Production Guarantees

- **ACID SQLite WAL Storage (`src/storage-sqlite.ts`):** Uses Node's built-in `node:sqlite` (`DatabaseSync`) with `WAL` journaling and `BEGIN IMMEDIATE` single-flight transactions behind clean `IdempotencyStore` and `DlqStore` interfaces (drop-in ready for Postgres or Redis).
- **Atomic Idempotency & Conflict Detection (`src/idempotency.ts`):** Canonical SHA-256 hashing over all 10 meaningful lead fields (`email`, `fullName`, `company`, `website`, `role`, `employeesCount`, `monthlyLeadVolume`, `budgetUsd`, `message`, `source`). Reusing an `X-Idempotency-Key` with any changed field returns `409 Conflict`; invalid explicit keys return `400`; TTL expiration and stale-lock lease recovery prevent wedged keys; parameterized SQLite bindings and null-prototype in-memory maps prevent prototype-key bugs (`constructor`, `__proto__`).
- **Real HubSpot CRM v3 Batch Upsert (`src/crm.ts`):** Calls `POST /crm/v3/objects/contacts/batch/upsert` (`idProperty: "email"`) with automatic `409` search-and-`PATCH` fallback, full-jitter exponential backoff honoring upstream HTTP `Retry-After` (seconds or HTTP-date), and zero fabricated fallback record IDs.
- **Decoupled CRM & Slack Delivery (`src/pipeline.ts`):** HubSpot upsert and Slack alerting never share a retry closure. If Slack returns `503` after HubSpot succeeds, HubSpot is **not** retried and the synced lead is **not** dumped into the CRM DLQ (`slackStatus: "failed"` + `slackWarning`).
- **Hardened Gemini Interactions Scorer (`src/scorer.ts`):** Uses `@google/genai` GA Interactions API (`ai.interactions.create`, `gemini-4-hydrogen`, `store: false` for lead PII hygiene), strict `6000ms` timeout (`AbortSignal.timeout`), sanitized JSON Schema for constrained decoding, `<untrusted_lead_data>` prompt-injection delimiter isolation, structured fallback logging, and explicit `scoredBy: "gemini" | "deterministic" | "deterministic_fallback"` + `fallbackReason?` attribution.
- **Defense-in-Depth HTTP Hardening (`src/server.ts`):** Constant-time (`crypto.timingSafeEqual`) HMAC-SHA256 verification (`X-Signature-256` + `X-Webhook-Timestamp` 5-minute replay window) and/or static `X-Webhook-Secret`, separate `ADMIN_API_KEY` protecting `/dlq`, `/dlq/replay`, and `/metrics`, `64 KiB` body cap (`413`), request timeouts, masked `500` responses with `X-Request-Id`, NDJSON logs, Prometheus metrics, and `SIGTERM`/`SIGINT` graceful drain.

## HTTP API & Error Contract

| Method & Route | Auth | Description | Status Codes |
| :--- | :--- | :--- | :--- |
| `GET /health` | None | Probes SQLite writability, pending DLQ depth, and active adapters (supports query strings e.g. `/health?probe=1`). | `200`, `503` |
| `POST /webhooks/leads` | `WEBHOOK_HMAC_SECRET` (`X-Signature-256` + `X-Webhook-Timestamp`) or `WEBHOOK_SHARED_SECRET` (`X-Webhook-Secret`) | Validates, deduplicates, enriches, scores, upserts CRM, and optionally notifies Slack. Honors `X-Idempotency-Key` and `X-Notification-Mode: n8n \| worker \| disabled`. | `200`, `202`, `400`, `401`, `409`, `413`, `429`, `500` |
| `GET /dlq` | `ADMIN_API_KEY` (`Authorization: Bearer` or `X-Admin-Api-Key`) | Lists dead-letter entries (supports `?status=pending\|replaying\|replayed`). Blocked (`403`) if webhook auth is enabled without `ADMIN_API_KEY`. | `200`, `401`, `403` |
| `POST /dlq/replay` | `ADMIN_API_KEY` | Concurrency-safe leased replay of pending DLQ entries. Skips `permanent` 4xx entries unless `{"includePermanent": true}` or `?includePermanent=true` is passed. Updates cached idempotency records with recovered `crmRecordId`. | `200`, `401`, `403`, `413` |
| `GET /metrics` | `ADMIN_API_KEY` | Operational counters and latency stats in JSON, or Prometheus exposition text with `?format=prometheus` or `Accept: text/plain`. | `200`, `401`, `403` |

## HubSpot CRM v3 Properties

By default (`HUBSPOT_ENABLE_CUSTOM_PROPERTIES=false`), `HubSpotCrmDestination` writes only standard HubSpot contact properties so live portals work immediately without `400 PROPERTY_DOESNT_EXIST` errors:
- `email`, `firstname`, optional `lastname` (omitted for single-word names — never writes `"-"`), `company`, `website` (corporate domains or explicit URLs only), `jobtitle`, and `hs_lead_status` (`OPEN` / `NEW` / `UNQUALIFIED`).

To also sync `lead_score`, `lead_tier`, and `qualification_notes`:

```bash
HUBSPOT_ACCESS_TOKEN=pat-... npm run setup:hubspot
# Then set HUBSPOT_ENABLE_CUSTOM_PROPERTIES=true in .env
```

## Quickstart (Local)

Requires Node.js `>= 24`.

```bash
npm install
cp .env.example .env

# Strict TypeScript check + clean production build (dist/ contains src/ only)
npm run typecheck
npm run build

# Full unit, adapter, security, and workflow.json validation suite
npm test

# Interactive end-to-end SQLite WAL + restart recovery demo
npm run demo

# Concurrency, duplicate burst, restart & double-replay chaos benchmark
npm run chaos

# Start compiled production server (reads .env automatically)
npm start
```

## Quickstart (Docker Compose: Worker + n8n)

Run the hardened worker container (`node:24-slim`, non-root `node` user, healthchecked) alongside n8n with shared persistent volumes:

```bash
cp .env.example .env
docker compose up --build
```

1. Open n8n at `http://localhost:5678` and import [`workflow.json`](./workflow.json) (**Workflows -> Import from File**; also mounted read-only at `/workflows/workflow.json`).
2. Create an **HTTP Header Auth** credential in n8n (`Name: X-Webhook-Secret`, `Value:` matching `WEBHOOK_SHARED_SECRET`) and attach it to **Enrich, Score & Sync Worker**. (Outside Docker, update the worker URL from `http://worker:3001/webhooks/leads` to `http://127.0.0.1:3001/webhooks/leads`.)
3. Attach your Slack credential to **Slack Hot Lead Alert** and **Slack DLQ Ops Alert**.

**Notification Ownership & n8n Runtime Safety:**
- `workflow.json` sends `X-Notification-Mode: n8n`, so the worker skips direct Slack webhooks (`slackStatus: "skipped"`) and n8n owns `#hot-leads` / `#ops-dlq-alerts` — preventing double Slack spam.
- **Enrich, Score & Sync Worker** uses `neverError: true`, `fullResponse: true`, and `onError: "continueRegularOutput"`, so HTTP `400`/`401`/`409`/`429` responses route through Switch v3.2's `error_or_other` fallback directly to **Respond to Webhook** without retrying or crashing.
- **Respond to Webhook** explicitly returns `$('Enrich, Score & Sync Worker').item.json.body` and `.statusCode` so Slack API responses never leak to webhook callers.

## Verified Chaos Benchmark Output (`npm run chaos`)

Executed locally on Node 26 against a real HTTP server backed by SQLite WAL, HMAC-SHA256 verification, full worker restart, and simultaneous replay races:

```json
{
  "phase1_concurrentDistinctLeads": {
    "sent": 30,
    "processed200": 30,
    "errors5xx": 0,
    "uniqueCrmRecords": 30,
    "totalMs": 83,
    "p50LatencyMs": 59.2,
    "p95LatencyMs": 74.58
  },
  "phase2_concurrentDuplicateBurst": {
    "sent": 25,
    "winnersProcessed": 1,
    "inFlightLocked429": 22,
    "cachedDuplicates200": 2,
    "errors5xx": 0,
    "crmWritesExecuted": 1
  },
  "phase3_restartAndConcurrentReplayAttack": {
    "transientQueued": 5,
    "permanentQueued": 1,
    "restartIdempotencyPreserved": true,
    "concurrentReplayRequests": 3,
    "totalCrmReplayWrites": 5,
    "permanentSkippedByDefault": true,
    "postRecoveryDuplicateReturnsRealCrmId": "hs_contact_1032"
  }
}
```
