import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import {
  type CrmDestination,
  InMemoryCrmDestination,
  InMemorySlackNotifier,
  type SlackNotifier,
} from '../src/crm.js';
import { HybridLeadEnricher } from '../src/enrichment.js';
import { loadEnvFileIfPresent, loadRuntimeConfig } from '../src/env.js';
import { InMemoryIdempotencyStore } from '../src/idempotency.js';
import { noopLogger, WorkerMetrics } from '../src/observability.js';
import { LeadQualificationPipeline } from '../src/pipeline.js';
import {
  InMemoryDlqStore,
  PermanentDeliveryError,
  TransientDeliveryError,
} from '../src/retry-dlq.js';
import { DeterministicRuleScorer, type LeadScorer } from '../src/scorer.js';
import { createLeadServer, signWebhookPayload } from '../src/server.js';
import { SqliteStorage } from '../src/storage-sqlite.js';

const tempDirs: string[] = [];
const storagesToClose: SqliteStorage[] = [];

function makeTempDir(): string {
  const dir = mkdtempSync(path.join(tmpdir(), 'demo1-test-'));
  tempDirs.push(dir);
  return dir;
}

function makeSqliteStorage(dir: string, options?: { ttlMs?: number; lockTtlMs?: number; nowFn?: () => number }): SqliteStorage {
  const storage = new SqliteStorage({
    dbPath: path.join(dir, 'worker.sqlite'),
    ...options,
  });
  storagesToClose.push(storage);
  return storage;
}

afterEach(() => {
  while (storagesToClose.length > 0) {
    storagesToClose.pop()?.close();
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) rmSync(dir, { recursive: true, force: true });
  }
});

describe('Demo 1 — Production Lead Qualification & CRM Sync Worker', () => {
  it('enriches, scores, upserts CRM, alerts Slack, and handles query-string routes over HTTP', async () => {
    const dir = makeTempDir();
    const storage = makeSqliteStorage(dir);
    const crm = new InMemoryCrmDestination();
    const slack = new InMemorySlackNotifier();
    const metrics = new WorkerMetrics();

    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: storage.idempotencyStore,
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm,
      slack,
      dlq: storage.dlqStore,
      baseDelayMs: 1,
      logger: noopLogger,
      metrics,
    });

    const server = createLeadServer({
      pipeline,
      dlq: storage.dlqStore,
      sharedSecret: 'test-webhook-secret',
      adminApiKey: 'test-admin-key',
      logger: noopLogger,
      metrics,
      checkStorageHealth: () => storage.checkHealth(),
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

    try {
      const { port } = server.address() as AddressInfo;
      const baseUrl = `http://127.0.0.1:${port}`;

      // Query-string health probe works without auth
      const healthRes = await fetch(`${baseUrl}/health?probe=1`);
      expect(healthRes.status).toBe(200);
      const healthBody = (await healthRes.json()) as {
        status: string;
        storage: { writable: boolean };
        dlqPendingCount: number;
      };
      expect(healthBody.status).toBe('ok');
      expect(healthBody.storage.writable).toBe(true);
      expect(healthBody.dlqPendingCount).toBe(0);

      // Unauthenticated webhook rejected
      const unauth = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({}),
      });
      expect(unauth.status).toBe(401);

      // Query-string webhook path routes cleanly
      const res = await fetch(`${baseUrl}/webhooks/leads?source=form`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-webhook-secret': 'test-webhook-secret',
          'x-idempotency-key': 'lead_req_1001',
        },
        body: JSON.stringify({
          fullName: 'Elena Vance',
          email: 'elena@vancelogistics.com',
          company: 'Vance Logistics',
          role: 'COO',
          employeesCount: 120,
          budgetUsd: 8000,
          source: 'linkedin_inbound',
          message: 'Need n8n CRM integration with HubSpot and invoice automation ASAP.',
        }),
      });

      expect(res.status).toBe(200);
      expect(res.headers.get('x-request-id')).toBeTruthy();
      const body = (await res.json()) as Record<string, unknown>;
      expect(body.status).toBe('processed');
      expect(body.duplicate).toBe(false);
      expect(body.scoredBy).toBe('deterministic');
      expect(body.slackNotified).toBe(true);
      expect(body.slackStatus).toBe('sent');
      expect(body.crmRecordId).toBe('hs_contact_1001');
      expect(body.crmAction).toBe('created');
      expect(crm.recordsByEmail.size).toBe(1);
      expect(slack.sentMessages).toHaveLength(1);

      // Metrics endpoint works in JSON and Prometheus formats with ADMIN_API_KEY
      const promRes = await fetch(`${baseUrl}/metrics?format=prometheus`, {
        headers: { authorization: 'Bearer test-admin-key' },
      });
      expect(promRes.status).toBe(200);
      const promText = await promRes.text();
      expect(promText).toContain('lead_worker_leads_total{status="processed"} 1');
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('enforces HMAC-SHA256 signatures, 5-minute replay window, and separate ADMIN_API_KEY for /dlq', async () => {
    const dir = makeTempDir();
    const storage = makeSqliteStorage(dir);
    let currentTimeMs = Date.UTC(2026, 11, 6, 12, 0, 0);
    const hmacSecret = 'prod-hmac-signing-secret';
    const adminApiKey = 'prod-admin-secret-only';

    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: storage.idempotencyStore,
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: new InMemoryCrmDestination(),
      slack: new InMemorySlackNotifier(),
      dlq: storage.dlqStore,
      logger: noopLogger,
    });

    const server = createLeadServer({
      pipeline,
      dlq: storage.dlqStore,
      hmacSecret,
      adminApiKey,
      logger: noopLogger,
      nowFn: () => currentTimeMs,
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

    try {
      const { port } = server.address() as AddressInfo;
      const baseUrl = `http://127.0.0.1:${port}`;
      const rawBody = JSON.stringify({
        fullName: 'Grace Hopper',
        email: 'grace@compilerops.io',
        company: 'CompilerOps',
        employeesCount: 80,
        budgetUsd: 5500,
        message: 'Urgent HubSpot CRM workflow needed this week.',
      });
      const validTs = Math.floor(currentTimeMs / 1000);
      const validSig = signWebhookPayload(hmacSecret, validTs, rawBody);

      // 1) Valid HMAC succeeds
      const okRes = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-webhook-timestamp': String(validTs),
          'x-signature-256': validSig,
          'x-idempotency-key': 'hmac_valid_001',
        },
        body: rawBody,
      });
      expect(okRes.status).toBe(200);

      // 2) Invalid signature rejected
      const badSigRes = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-webhook-timestamp': String(validTs),
          'x-signature-256': `sha256=${'0'.repeat(64)}`,
        },
        body: rawBody,
      });
      expect(badSigRes.status).toBe(401);

      // 3) Tampered payload rejected
      const tamperedRes = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-webhook-timestamp': String(validTs),
          'x-signature-256': validSig,
        },
        body: rawBody.replace('CompilerOps', 'TamperedCorp'),
      });
      expect(tamperedRes.status).toBe(401);

      // 4) Expired timestamp (> 5 minutes old) rejected
      const expiredTs = validTs - 301;
      const expiredSig = signWebhookPayload(hmacSecret, expiredTs, rawBody);
      const expiredRes = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-webhook-timestamp': String(expiredTs),
          'x-signature-256': expiredSig,
        },
        body: rawBody,
      });
      expect(expiredRes.status).toBe(401);

      // 5) Webhook caller CANNOT dump lead PII from /dlq using webhook secret
      const dlqWithWebhookSecret = await fetch(`${baseUrl}/dlq`, {
        headers: {
          'x-webhook-secret': hmacSecret,
          'x-admin-api-key': hmacSecret,
        },
      });
      expect(dlqWithWebhookSecret.status).toBe(401);

      // 6) Valid ADMIN_API_KEY accesses /dlq
      const dlqWithAdminKey = await fetch(`${baseUrl}/dlq`, {
        headers: { 'x-admin-api-key': adminApiKey },
      });
      expect(dlqWithAdminKey.status).toBe(200);

      // Advance clock past tolerance to confirm future/stale check
      currentTimeMs += 400_000;
      const replayedRes = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-webhook-timestamp': String(validTs),
          'x-signature-256': validSig,
        },
        body: rawBody,
      });
      expect(replayedRes.status).toBe(401);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('blocks /dlq with 403 when webhook auth is configured without ADMIN_API_KEY', async () => {
    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: new InMemoryIdempotencyStore(),
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: new InMemoryCrmDestination(),
      dlq: new InMemoryDlqStore(),
      logger: noopLogger,
    });
    const server = createLeadServer({
      pipeline,
      dlq: new InMemoryDlqStore(),
      sharedSecret: 'webhook-only-secret',
      logger: noopLogger,
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

    try {
      const { port } = server.address() as AddressInfo;
      const res = await fetch(`http://127.0.0.1:${port}/dlq`, {
        headers: { 'x-webhook-secret': 'webhook-only-secret' },
      });
      expect(res.status).toBe(403);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('handles prototype-pollution keys cleanly (constructor, __proto__) without false 409s', async () => {
    const dir = makeTempDir();
    const storage = makeSqliteStorage(dir);
    const stores = [
      { name: 'sqlite', store: storage.idempotencyStore },
      { name: 'in_memory', store: new InMemoryIdempotencyStore() },
    ];

    const payload = {
      fullName: 'Ada Lovelace',
      email: 'ada@analytical.io',
      company: 'Analytical Engines',
      employeesCount: 55,
      budgetUsd: 5200,
      message: 'Automating HubSpot intake with n8n this week.',
    };

    for (const { store } of stores) {
      const pipeline = new LeadQualificationPipeline({
        idempotencyStore: store,
        enricher: new HybridLeadEnricher(),
        scorer: new DeterministicRuleScorer(),
        crm: new InMemoryCrmDestination(),
        slack: new InMemorySlackNotifier(),
        dlq: new InMemoryDlqStore(),
        logger: noopLogger,
      });

      for (const dangerousKey of ['constructor', '__proto__', 'toString']) {
        const first = await pipeline.process(payload, dangerousKey);
        expect(first.status).toBe('processed');
        expect(first.duplicate).toBe(false);

        const second = await pipeline.process(payload, dangerousKey);
        expect(second.status).toBe('duplicate');
        expect(second.duplicate).toBe(true);
        expect(second.crmRecordId).toBe(first.crmRecordId);
      }
    }
  });

  it('returns 409 Conflict when same X-Idempotency-Key is reused with any modified lead field, and 400 for invalid key', async () => {
    const dir = makeTempDir();
    const storage = makeSqliteStorage(dir);
    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: storage.idempotencyStore,
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: new InMemoryCrmDestination(),
      slack: new InMemorySlackNotifier(),
      dlq: storage.dlqStore,
      logger: noopLogger,
    });
    const server = createLeadServer({ pipeline, dlq: storage.dlqStore, logger: noopLogger });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

    try {
      const { port } = server.address() as AddressInfo;
      const baseUrl = `http://127.0.0.1:${port}`;
      const baseLead = {
        fullName: 'Samir Patel',
        email: 'samir@acmeops.io',
        company: 'Acme Ops',
        role: 'VP Ops',
        employeesCount: 35,
        budgetUsd: 2500,
        message: 'Looking to automate inbound lead qualification in n8n.',
      };

      // Invalid short X-Idempotency-Key MUST return 400 (never silently ignored)
      const shortKeyRes = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-idempotency-key': 'short',
        },
        body: JSON.stringify(baseLead),
      });
      expect(shortKeyRes.status).toBe(400);

      // Valid first request
      const okRes = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-idempotency-key': 'conflict_check_001',
        },
        body: JSON.stringify(baseLead),
      });
      expect(okRes.status).toBe(200);

      // Same key with changed budgetUsd -> 409 Conflict!
      const conflictRes = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-idempotency-key': 'conflict_check_001',
        },
        body: JSON.stringify({ ...baseLead, budgetUsd: 9500 }),
      });
      expect(conflictRes.status).toBe(409);

      // Same key with changed fullName -> 409 Conflict!
      const nameConflictRes = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-idempotency-key': 'conflict_check_001',
        },
        body: JSON.stringify({ ...baseLead, fullName: 'Different Person' }),
      });
      expect(nameConflictRes.status).toBe(409);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('rejects oversized bodies (> 64 KiB) with 413 and masks internal HTTP 500 stack traces', async () => {
    const crashingScorer: LeadScorer = {
      async score() {
        throw new Error('EACCES: secret host path /private/etc/shadow leaked');
      },
    };
    const dlq = new InMemoryDlqStore();
    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: new InMemoryIdempotencyStore(),
      enricher: new HybridLeadEnricher(),
      scorer: crashingScorer,
      crm: new InMemoryCrmDestination(),
      dlq,
      logger: noopLogger,
    });
    const server = createLeadServer({ pipeline, dlq, logger: noopLogger });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

    try {
      const { port } = server.address() as AddressInfo;
      const baseUrl = `http://127.0.0.1:${port}`;

      // 1) Oversized body (> 64 KiB) -> 413 Payload Too Large
      const hugePayload = JSON.stringify({
        fullName: 'Oversized Lead',
        email: 'big@example.com',
        company: 'HugeCo',
        message: 'A'.repeat(70 * 1024),
      });
      const res413 = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: hugePayload,
      });
      expect(res413.status).toBe(413);

      // 2) Internal exception -> 500 with NO leaked host path or stack trace
      const res500 = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          fullName: 'Valid Lead',
          email: 'valid@example.com',
          company: 'Example Inc',
          message: 'Need workflow automation ASAP.',
        }),
      });
      expect(res500.status).toBe(500);
      const err500 = (await res500.json()) as { error: string; requestId: string };
      expect(err500.error).toBe('Internal server error');
      expect(err500.requestId).toBeTruthy();
      expect(JSON.stringify(err500)).not.toContain('/private/etc/shadow');
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('decouples CRM from Slack: Slack 503 NEVER retries HubSpot or queues lead into CRM DLQ', async () => {
    let crmCalls = 0;
    let slackCalls = 0;
    const realCrm = new InMemoryCrmDestination();
    const countingCrm: CrmDestination = {
      async upsertLead(lead, enrichment, qualification) {
        crmCalls += 1;
        return realCrm.upsertLead(lead, enrichment, qualification);
      },
    };
    const brokenSlack: SlackNotifier = {
      async notifyHotLead() {
        slackCalls += 1;
        throw new TransientDeliveryError('Slack 503 outage', 503);
      },
    };

    const dlq = new InMemoryDlqStore();
    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: new InMemoryIdempotencyStore(),
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: countingCrm,
      slack: brokenSlack,
      dlq,
      maxAttempts: 3,
      slackMaxAttempts: 2,
      baseDelayMs: 1,
      sleepFn: async () => {},
      logger: noopLogger,
    });

    const result = await pipeline.process(
      {
        fullName: 'Elena Vance',
        email: 'elena@vancelogistics.com',
        company: 'Vance Logistics',
        employeesCount: 150,
        budgetUsd: 9000,
        message: 'Urgent HubSpot CRM workflow needed this week.',
      },
      'decoupled_slack_test_001',
    );

    expect(result.status).toBe('processed');
    expect(result.crmRecordId).toBe('hs_contact_1001');
    expect(result.dlqEntryId).toBeNull();
    expect(result.slackNotified).toBe(false);
    expect(result.slackStatus).toBe('failed');
    expect(result.slackWarning).toContain('Slack 503 outage');
    expect(crmCalls).toBe(1); // HubSpot MUST NOT be retried when Slack fails!
    expect(slackCalls).toBe(2);
    expect(await dlq.list()).toHaveLength(0);
  });

  it('skips worker Slack alerts when X-Notification-Mode: n8n is sent (preventing double alerts)', async () => {
    const slack = new InMemorySlackNotifier();
    const dlq = new InMemoryDlqStore();
    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: new InMemoryIdempotencyStore(),
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: new InMemoryCrmDestination(),
      slack,
      dlq,
      logger: noopLogger,
    });
    const server = createLeadServer({ pipeline, dlq, logger: noopLogger });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

    try {
      const { port } = server.address() as AddressInfo;
      const res = await fetch(`http://127.0.0.1:${port}/webhooks/leads`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-notification-mode': 'n8n',
        },
        body: JSON.stringify({
          fullName: 'Elena Vance',
          email: 'elena@vancelogistics.com',
          company: 'Vance Logistics',
          employeesCount: 150,
          budgetUsd: 9000,
          message: 'Urgent HubSpot CRM workflow needed this week.',
        }),
      });
      expect(res.status).toBe(200);
      const body = (await res.json()) as { slackNotified: boolean; slackStatus: string };
      expect(body.slackNotified).toBe(false);
      expect(body.slackStatus).toBe('skipped');
      expect(slack.sentMessages).toHaveLength(0);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('persists SQLite WAL idempotency & DLQ across full restart, skips permanent 4xx by default, prevents concurrent double replay, and updates cached crmRecordId on recovery', async () => {
    const dir = makeTempDir();
    const dbPath = path.join(dir, 'restart-test.sqlite');
    let crmMode: 'outage' | 'permanent' | 'healthy' = 'outage';
    let crmCalls = 0;
    const realCrm = new InMemoryCrmDestination();

    const guardedCrm: CrmDestination = {
      async upsertLead(lead, enrichment, qualification) {
        crmCalls += 1;
        await new Promise((r) => setTimeout(r, 5));
        if (crmMode === 'outage') {
          throw new TransientDeliveryError('HubSpot 503 outage', 503);
        }
        if (crmMode === 'permanent') {
          throw new PermanentDeliveryError('HubSpot 422 invalid enum value', 422);
        }
        return realCrm.upsertLead(lead, enrichment, qualification);
      },
    };

    // Boot #1
    let storage = new SqliteStorage({ dbPath });
    let pipeline = new LeadQualificationPipeline({
      idempotencyStore: storage.idempotencyStore,
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: guardedCrm,
      slack: new InMemorySlackNotifier(),
      dlq: storage.dlqStore,
      maxAttempts: 3,
      baseDelayMs: 1,
      sleepFn: async () => {},
      logger: noopLogger,
    });

    const transientLead = {
      fullName: 'Noah Brooks',
      email: 'noah@freightpulse.com',
      company: 'FreightPulse',
      employeesCount: 55,
      budgetUsd: 5500,
      message: 'Need n8n CRM integration ASAP.',
    };
    const rTransient = await pipeline.process(transientLead, 'restart_transient_001');
    expect(rTransient.status).toBe('dlq_queued');
    expect(rTransient.attempts).toBe(3);

    crmMode = 'permanent';
    const permanentLead = {
      fullName: 'Mia Vega',
      email: 'mia@cloudcraft.dev',
      company: 'CloudCraft',
      message: 'Looking for CRM automation.',
    };
    const rPermanent = await pipeline.process(permanentLead, 'restart_permanent_002');
    expect(rPermanent.status).toBe('dlq_queued');
    expect(rPermanent.attempts).toBe(1); // Permanent 4xx does NOT retry

    // Simulate process restart: close DB completely and re-open fresh SqliteStorage
    storage.close();
    storage = new SqliteStorage({ dbPath });
    storagesToClose.push(storage);
    pipeline = new LeadQualificationPipeline({
      idempotencyStore: storage.idempotencyStore,
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: guardedCrm,
      slack: new InMemorySlackNotifier(),
      dlq: storage.dlqStore,
      logger: noopLogger,
    });

    // Recover CRM & fire two concurrent replays -> zero double replay, permanent skipped by default
    crmMode = 'healthy';
    const callsBeforeReplay = crmCalls;
    const [rep1, rep2] = await Promise.all([
      pipeline.replayDeadLetters(),
      pipeline.replayDeadLetters(),
    ]);

    expect(rep1.replayedIds.length + rep2.replayedIds.length).toBe(1);
    expect(crmCalls - callsBeforeReplay).toBe(1);
    expect(rep1.skippedPermanent + rep2.skippedPermanent).toBeGreaterThanOrEqual(1);

    // Duplicate webhook AFTER DLQ recovery MUST return the real crmRecordId!
    const dupAfterRecovery = await pipeline.process(transientLead, 'restart_transient_001');
    expect(dupAfterRecovery.status).toBe('duplicate');
    expect(dupAfterRecovery.duplicate).toBe(true);
    expect(dupAfterRecovery.crmRecordId).toBe('hs_contact_1001');

    // Explicit includePermanent: true replays the permanent 4xx entry once schema is fixed
    const permReplay = await pipeline.replayDeadLetters({ includePermanent: true });
    expect(permReplay.replayedIds).toHaveLength(1);
    expect(permReplay.skippedPermanent).toBe(0);
    expect(realCrm.recordsByEmail.size).toBe(2);
  });

  it('expires stale idempotency locks and TTL-expired completed records cleanly', async () => {
    const dir = makeTempDir();
    let nowMs = 1_700_000_000_000;
    const storage = makeSqliteStorage(dir, {
      ttlMs: 10_000,
      lockTtlMs: 2_000,
      nowFn: () => nowMs,
    });

    // 1) Acquire lock and simulate worker crash (lock never released)
    const firstLock = await storage.idempotencyStore.acquireOrGet('stale_lock_key_01', 'hash_a');
    expect(firstLock.kind).toBe('acquired');

    // Before lease expiry -> in_progress
    nowMs += 1_000;
    const whileLocked = await storage.idempotencyStore.acquireOrGet('stale_lock_key_01', 'hash_a');
    expect(whileLocked.kind).toBe('in_progress');

    // After lease expiry -> stale lock cleanly taken over!
    nowMs += 1_500;
    const reclaimed = await storage.idempotencyStore.acquireOrGet('stale_lock_key_01', 'hash_a');
    expect(reclaimed.kind).toBe('acquired');

    if (reclaimed.kind === 'acquired') {
      await storage.idempotencyStore.complete('stale_lock_key_01', reclaimed.lockToken, {
        key: 'stale_lock_key_01',
        payloadHash: 'hash_a',
        createdAt: new Date(nowMs).toISOString(),
        expiresAt: new Date(nowMs + 10_000).toISOString(),
        result: {
          status: 'processed',
          idempotencyKey: 'stale_lock_key_01',
          duplicate: false,
          lead: {
            fullName: 'Test Lead',
            email: 'test@example.com',
            company: 'Example',
            message: 'Need automation help.',
            source: 'website_form',
          },
          enrichment: {
            domain: 'example.com',
            isCorporateDomain: true,
            estimatedIndustry: 'General SMB / B2B',
            estimatedHeadcountBand: '1-10',
            signals: [],
            enrichedVia: 'heuristic',
          },
          qualification: {
            score: 50,
            tier: 'warm',
            intentSignals: ['Corporate domain'],
            recommendedOwner: 'smb_ae',
            nextAction: 'Schedule call',
            reasoning: 'Solid SMB lead.',
            confidence: 0.57,
          },
          scoredBy: 'deterministic',
          crmRecordId: 'hs_1',
          crmAction: 'created',
          slackNotified: false,
          slackStatus: 'skipped',
          attempts: 1,
          dlqEntryId: null,
          processedAt: new Date(nowMs).toISOString(),
        },
      });
    }

    // Cached before TTL expires
    nowMs += 5_000;
    expect((await storage.idempotencyStore.acquireOrGet('stale_lock_key_01', 'hash_a')).kind).toBe(
      'cached',
    );

    // Expired after TTL -> can be freshly acquired even with a new payload hash
    nowMs += 6_000;
    expect((await storage.idempotencyStore.acquireOrGet('stale_lock_key_01', 'hash_b')).kind).toBe(
      'acquired',
    );
  });

  it('loads .env cleanly without overriding pre-existing process.env values', () => {
    const dir = makeTempDir();
    const envPath = path.join(dir, '.env.test');
    writeFileSync(
      envPath,
      [
        'DEMO_ENV_PRESET=from-file',
        'DEMO_ENV_LOADED=loaded-from-file',
        'HUBSPOT_CUSTOM_PROPERTIES=true',
      ].join('\n'),
      'utf8',
    );

    process.env.DEMO_ENV_PRESET = 'already-set';
    delete process.env.DEMO_ENV_LOADED;
    try {
      expect(loadEnvFileIfPresent(envPath)).toBe(true);
      expect(process.env.DEMO_ENV_PRESET).toBe('already-set');
      expect(process.env.DEMO_ENV_LOADED).toBe('loaded-from-file');

      const cfg = loadRuntimeConfig({
        SQLITE_DB_PATH: '/tmp/custom.sqlite',
        ENRICHMENT_API_URL: 'https://enrich.example.com',
        ENRICHMENT_API_KEY: 'enr_secret',
        WEBHOOK_HMAC_SECRET: 'hmac_secret',
        ADMIN_API_KEY: 'admin_secret',
        HUBSPOT_CUSTOM_PROPERTIES: 'true',
      });
      expect(cfg.sqliteDbPath).toBe('/tmp/custom.sqlite');
      expect(cfg.enrichmentApiUrl).toBe('https://enrich.example.com');
      expect(cfg.enrichmentApiKey).toBe('enr_secret');
      expect(cfg.webhookHmacSecret).toBe('hmac_secret');
      expect(cfg.adminApiKey).toBe('admin_secret');
      expect(cfg.hubspotEnableCustomProperties).toBe(true);
    } finally {
      delete process.env.DEMO_ENV_PRESET;
      delete process.env.DEMO_ENV_LOADED;
      delete process.env.HUBSPOT_CUSTOM_PROPERTIES;
    }
  });
});
