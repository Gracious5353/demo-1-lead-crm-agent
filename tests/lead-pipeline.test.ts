import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import {
  type CrmDestination,
  InMemoryCrmDestination,
  InMemorySlackNotifier,
} from '../src/crm.js';
import { HybridLeadEnricher } from '../src/enrichment.js';
import { FileIdempotencyStore, InMemoryIdempotencyStore } from '../src/idempotency.js';
import { LeadQualificationPipeline } from '../src/pipeline.js';
import {
  DeadLetterQueue,
  PermanentDeliveryError,
  TransientDeliveryError,
} from '../src/retry-dlq.js';
import { DeterministicRuleScorer, type LeadScorer } from '../src/scorer.js';
import { createLeadServer } from '../src/server.js';

const tempDirs: string[] = [];

function makeTempDir(): string {
  const dir = mkdtempSync(path.join(tmpdir(), 'demo1-test-'));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) rmSync(dir, { recursive: true, force: true });
  }
});

describe('Demo 1 — AI Lead Qualification & CRM Sync Pipeline', () => {
  it('enriches, scores, upserts CRM, and alerts Slack for a valid hot lead over HTTP', async () => {
    const dir = makeTempDir();
    const crm = new InMemoryCrmDestination();
    const slack = new InMemorySlackNotifier();
    const dlq = new DeadLetterQueue(path.join(dir, 'dlq.jsonl'));
    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: new FileIdempotencyStore(path.join(dir, 'idempotency.json')),
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm,
      slack,
      dlq,
      baseDelayMs: 1,
    });

    const server = createLeadServer({ pipeline, dlq, sharedSecret: 'test-secret' });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

    try {
      const { port } = server.address() as AddressInfo;
      const baseUrl = `http://127.0.0.1:${port}`;

      const unauth = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({}),
      });
      expect(unauth.status).toBe(401);

      const res = await fetch(`${baseUrl}/webhooks/leads`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-webhook-secret': 'test-secret',
          'x-idempotency-key': 'lead_req_1001',
        },
        body: JSON.stringify({
          fullName: 'Elena Vance',
          email: 'elena@vancelogistics.com',
          company: 'Vance Logistics',
          employeesCount: 120,
          budgetUsd: 8000,
          source: 'linkedin_inbound',
          message: 'Need n8n CRM integration with HubSpot and invoice automation ASAP.',
        }),
      });

      expect(res.status).toBe(200);
      const body = (await res.json()) as Record<string, unknown>;
      expect(body.status).toBe('processed');
      expect(body.duplicate).toBe(false);
      expect(body.slackNotified).toBe(true);
      expect(body.crmRecordId).toBe('hs_contact_1001');
      expect(crm.recordsByEmail.size).toBe(1);
      expect(slack.sentMessages).toHaveLength(1);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('deduplicates repeated webhooks without calling scorer or CRM a second time', async () => {
    const dir = makeTempDir();
    let scorerCalls = 0;
    const baseScorer = new DeterministicRuleScorer();
    const spyScorer: LeadScorer = {
      async score(lead, enrichment) {
        scorerCalls += 1;
        return baseScorer.score(lead, enrichment);
      },
    };

    const crm = new InMemoryCrmDestination();
    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: new FileIdempotencyStore(path.join(dir, 'idempotency.json')),
      enricher: new HybridLeadEnricher(),
      scorer: spyScorer,
      crm,
      slack: new InMemorySlackNotifier(),
      dlq: new DeadLetterQueue(path.join(dir, 'dlq.jsonl')),
    });

    const payload = {
      fullName: 'Samir Patel',
      email: 'samir@acmeops.io',
      company: 'Acme Ops',
      employeesCount: 35,
      budgetUsd: 2500,
      message: 'Looking to automate inbound lead qualification in n8n.',
    };

    const first = await pipeline.process(payload, 'idem_key_abc123');
    const second = await pipeline.process(payload, 'idem_key_abc123');

    expect(first.status).toBe('processed');
    expect(second.status).toBe('duplicate');
    expect(second.duplicate).toBe(true);
    expect(second.crmRecordId).toBe(first.crmRecordId);
    expect(scorerCalls).toBe(1);
    expect(crm.recordsByEmail.size).toBe(1);
  });

  it('rejects malformed payloads with HTTP 400 and Zod field details', async () => {
    const dir = makeTempDir();
    const dlq = new DeadLetterQueue(path.join(dir, 'dlq.jsonl'));
    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: new InMemoryIdempotencyStore(),
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: new InMemoryCrmDestination(),
      slack: new InMemorySlackNotifier(),
      dlq,
    });
    const server = createLeadServer({ pipeline, dlq });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

    try {
      const { port } = server.address() as AddressInfo;
      const res = await fetch(`http://127.0.0.1:${port}/webhooks/leads`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          fullName: 'A',
          email: 'not-an-email',
          company: '',
          message: 'hi',
        }),
      });
      expect(res.status).toBe(400);
      const errBody = (await res.json()) as { error: string; issues: Array<{ path: string }> };
      expect(errBody.error).toBe('Validation failed');
      expect(errBody.issues.map((i) => i.path)).toEqual(
        expect.arrayContaining(['fullName', 'email', 'company', 'message']),
      );
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('retries transient CRM errors and succeeds before exhausting attempts', async () => {
    const dir = makeTempDir();
    let crmAttempts = 0;
    const realCrm = new InMemoryCrmDestination();
    const flakyCrm: CrmDestination = {
      async upsertLead(lead, enrichment, qualification) {
        crmAttempts += 1;
        if (crmAttempts < 3) {
          throw new TransientDeliveryError(`HubSpot 429 rate limit (#${crmAttempts})`, 429);
        }
        return realCrm.upsertLead(lead, enrichment, qualification);
      },
    };

    const dlq = new DeadLetterQueue(path.join(dir, 'dlq.jsonl'));
    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: new InMemoryIdempotencyStore(),
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: flakyCrm,
      slack: new InMemorySlackNotifier(),
      dlq,
      maxAttempts: 3,
      baseDelayMs: 1,
      sleepFn: async () => {},
    });

    const result = await pipeline.process({
      fullName: 'Claire Novak',
      email: 'claire@brightscale.ai',
      company: 'BrightScale AI',
      employeesCount: 60,
      budgetUsd: 5000,
      message: 'Urgent HubSpot + AI scoring workflow needed.',
    });

    expect(result.status).toBe('processed');
    expect(result.attempts).toBe(3);
    expect(result.dlqEntryId).toBeNull();
    expect(await dlq.list()).toHaveLength(0);
  });

  it('queues exhausted/permanent failures in DLQ and replays cleanly once CRM recovers', async () => {
    const dir = makeTempDir();
    let failingMode: 'outage' | 'permanent' | 'healthy' = 'outage';
    const realCrm = new InMemoryCrmDestination();

    const guardedCrm: CrmDestination = {
      async upsertLead(lead, enrichment, qualification) {
        if (failingMode === 'outage') {
          throw new TransientDeliveryError('HubSpot 503 service unavailable', 503);
        }
        if (failingMode === 'permanent') {
          throw new PermanentDeliveryError('Invalid HubSpot property schema', 422);
        }
        return realCrm.upsertLead(lead, enrichment, qualification);
      },
    };

    const dlq = new DeadLetterQueue(path.join(dir, 'dlq.jsonl'));
    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: new InMemoryIdempotencyStore(),
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: guardedCrm,
      slack: new InMemorySlackNotifier(),
      dlq,
      maxAttempts: 3,
      baseDelayMs: 1,
      sleepFn: async () => {},
    });

    const failedTransient = await pipeline.process({
      fullName: 'Noah Brooks',
      email: 'noah@freightpulse.com',
      company: 'FreightPulse',
      employeesCount: 45,
      budgetUsd: 4000,
      message: 'Need n8n CRM integration ASAP.',
    });

    expect(failedTransient.status).toBe('dlq_queued');
    expect(failedTransient.attempts).toBe(3);
    expect(failedTransient.dlqEntryId).toMatch(/^dlq_/);

    failingMode = 'permanent';
    const failedPermanent = await pipeline.process({
      fullName: 'Mia Vega',
      email: 'mia@cloudcraft.dev',
      company: 'CloudCraft',
      message: 'Looking for CRM automation.',
    });
    // Permanent error must NOT waste retry attempts
    expect(failedPermanent.status).toBe('dlq_queued');
    expect(failedPermanent.attempts).toBe(1);

    failingMode = 'healthy';
    const replay = await pipeline.replayDeadLetters();
    expect(replay.attempted).toBe(2);
    expect(replay.replayedIds).toHaveLength(2);
    expect(replay.stillFailing).toHaveLength(0);
    expect(realCrm.recordsByEmail.size).toBe(2);

    const entriesAfter = await dlq.list();
    expect(entriesAfter.every((e) => e.status === 'replayed')).toBe(true);
  });

  it('includes a valid importable n8n workflow.json without hardcoded secrets', () => {
    const raw = readFileSync(path.resolve(import.meta.dirname, '../workflow.json'), 'utf8');
    const wf = JSON.parse(raw) as {
      name: string;
      nodes: Array<{ id: string; name: string; type: string }>;
      connections: Record<string, unknown>;
    };

    expect(wf.name).toBeTruthy();
    expect(wf.nodes.length).toBeGreaterThanOrEqual(6);
    expect(Object.keys(wf.connections).length).toBeGreaterThanOrEqual(5);
    expect(raw).not.toMatch(/sk-[A-Za-z0-9]{20,}|AIza[0-9A-Za-z-_]{30,}|xoxb-/);
  });
});
