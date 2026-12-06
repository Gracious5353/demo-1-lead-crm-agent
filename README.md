# Demo 1: AI Lead Qualification & CRM Sync (`n8n` + TypeScript Worker)

A production-ready inbound lead qualification system pairing an importable `n8n` workflow (`workflow.json`) with a strictly typed TypeScript worker.

Most `Webhook -> LLM -> CRM` setups break under real traffic: duplicate form retries create duplicate HubSpot contacts, transient `429`/`503` responses drop leads silently, and unvalidated LLM JSON crashes downstream nodes. This demo solves all three cleanly.

## Architecture

```mermaid
flowchart LR
    A["Inbound Form / LinkedIn Webhook"] --> B["n8n Webhook Trigger"]
    B --> C["Normalize + Resolve X-Idempotency-Key"]
    C --> D["TS Worker: POST /webhooks/leads"]
    D --> E{"Zod Schema & Idempotency Check"}
    E -- "Invalid" --> F["HTTP 400 Field Errors"]
    E -- "Duplicate Key" --> G["Return Cached Result (No Re-bill)"]
    E -- "New Lead" --> H["Domain & Firmographic Enrichment"]
    H --> I["AI Scorer (Gemini / Deterministic Fallback)"]
    I --> J["Retry Wrapper (Exponential Backoff)"]
    J -- "Success" --> K["HubSpot Contact Upsert + Slack #hot-leads"]
    J -- "4xx / Exhausted 5xx" --> L["JSONL Dead-Letter Queue + Slack #ops-dlq-alerts"]
    L --> M["POST /dlq/replay Recovery"]
```

## Production Guarantees

- **Strict Schema Validation:** Inbound leads and AI scoring outputs are validated with `zod` (`src/schemas.ts`).
- **Idempotency Keys:** Explicit `X-Idempotency-Key` or canonical SHA-256 fallback (`src/idempotency.ts`) stops duplicate webhook retries from re-running AI calls or duplicating CRM records.
- **Transient vs. Permanent Error Classification:** `429`/`5xx` responses retry with exponential backoff; `4xx` schema rejections skip retries and write directly to the JSONL Dead-Letter Queue (`src/retry-dlq.ts`).
- **Zero-Key Local Demo & Optional Live Integrations:** Runs out of the box with deterministic scoring and in-memory CRM/Slack adapters, or switches to `@google/genai` (`gemini-4-hydrogen`), HubSpot CRM v3, and Slack webhooks via `.env`.

## Quickstart

```bash
npm install
cp .env.example .env

# Run strict TypeScript check and full integration test suite
npm run typecheck
npm test

# Run the interactive end-to-end CLI walkthrough (hot lead + duplicate + outage/DLQ replay)
npm run demo

# Start the HTTP worker for n8n on http://127.0.0.1:3001
npm start
```

## Importing into n8n

1. Start the worker (`npm start`) and set `WORKER_BASE_URL` (default `http://127.0.0.1:3001`) and optional `WEBHOOK_SHARED_SECRET` in your n8n environment variables.
2. Import [`workflow.json`](./workflow.json) in n8n (**Workflows -> Import from File**).
3. Connect your Slack credential to **Slack Hot Lead Alert** and **Slack DLQ Ops Alert** (and configure `HUBSPOT_ACCESS_TOKEN` in `.env` for live HubSpot upserts).

## API Endpoints

- `GET /health` — Service health probe
- `POST /webhooks/leads` — Validate, deduplicate, enrich, score, and sync an inbound lead
- `GET /dlq` — Inspect pending and replayed dead-letter items
- `POST /dlq/replay` — Replay pending dead-letter entries once downstream recovers

## Sample Output (`npm run demo`)

```text
1) Processing hot inbound lead...
{ status: 'processed', score: 100, tier: 'hot', crmRecordId: 'hs_contact_1001', slackNotified: true }

2) Re-sending duplicate webhook (same idempotency key)...
{ status: 'duplicate', duplicate: true, crmRecordCount: 1 }

3) Simulating HubSpot 503 outage -> retries -> DLQ -> recovery replay...
{ status: 'dlq_queued', attempts: 3, dlqEntryId: 'dlq_...' }
{ replay: { attempted: 1, replayedIds: ['dlq_...'], stillFailing: [] }, crmRecordCountAfterReplay: 2 }
```
