import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import {
  type CrmDestination,
  InMemoryCrmDestination,
  InMemorySlackNotifier,
} from '../src/crm.js';
import { HybridLeadEnricher } from '../src/enrichment.js';
import { noopLogger, WorkerMetrics } from '../src/observability.js';
import { LeadQualificationPipeline } from '../src/pipeline.js';
import { PermanentDeliveryError, TransientDeliveryError } from '../src/retry-dlq.js';
import { DeterministicRuleScorer } from '../src/scorer.js';
import { createLeadServer, signWebhookPayload } from '../src/server.js';
import { SqliteStorage } from '../src/storage-sqlite.js';

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return Math.round((sorted[idx] ?? 0) * 100) / 100;
}

async function main(): Promise<void> {
  const tempDir = mkdtempSync(path.join(tmpdir(), 'lead-chaos-'));
  const dbPath = path.join(tempDir, 'chaos-worker.sqlite');
  const hmacSecret = 'chaos-hmac-secret-2026';
  const adminApiKey = 'chaos-admin-key-2026';

  const realCrm = new InMemoryCrmDestination();
  let crmMode: 'healthy' | 'outage_503' | 'permanent_422' = 'healthy';
  let crmCallCount = 0;

  const chaosCrm: CrmDestination = {
    async upsertLead(lead, enrichment, qualification) {
      crmCallCount += 1;
      // Add realistic tiny async yield so concurrent bursts genuinely overlap in flight
      await new Promise((r) => setTimeout(r, 3));
      if (crmMode === 'outage_503') {
        throw new TransientDeliveryError('Simulated HubSpot 503 outage', 503);
      }
      if (crmMode === 'permanent_422') {
        throw new PermanentDeliveryError('Simulated HubSpot 422 schema mismatch', 422);
      }
      return realCrm.upsertLead(lead, enrichment, qualification);
    },
  };

  const slack = new InMemorySlackNotifier();

  const startInstance = async () => {
    const storage = new SqliteStorage({ dbPath });
    const metrics = new WorkerMetrics();
    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: storage.idempotencyStore,
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: chaosCrm,
      slack,
      dlq: storage.dlqStore,
      maxAttempts: 3,
      baseDelayMs: 2,
      sleepFn: async () => {},
      logger: noopLogger,
      metrics,
    });
    const server = createLeadServer({
      pipeline,
      dlq: storage.dlqStore,
      hmacSecret,
      adminApiKey,
      logger: noopLogger,
      metrics,
      checkStorageHealth: () => storage.checkHealth(),
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const { port } = server.address() as AddressInfo;
    return {
      storage,
      server,
      baseUrl: `http://127.0.0.1:${port}`,
      close: async () => {
        await new Promise<void>((resolve) => server.close(() => resolve()));
        storage.close();
      },
    };
  };

  const postSignedLead = async (
    baseUrl: string,
    payload: Record<string, unknown>,
    idempotencyKey?: string,
  ) => {
    const rawBody = JSON.stringify(payload);
    const ts = Math.floor(Date.now() / 1000);
    const sig = signWebhookPayload(hmacSecret, ts, rawBody);
    const t0 = performance.now();
    const res = await fetch(`${baseUrl}/webhooks/leads`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-webhook-timestamp': String(ts),
        'x-signature-256': sig,
        ...(idempotencyKey ? { 'x-idempotency-key': idempotencyKey } : {}),
      },
      body: rawBody,
    });
    const latencyMs = performance.now() - t0;
    const body = (await res.json()) as Record<string, unknown>;
    return { status: res.status, body, latencyMs };
  };

  let instance = await startInstance();

  try {
    // Phase 1: 30 concurrent distinct leads
    const distinctCount = 30;
    const p1Start = performance.now();
    const p1Results = await Promise.all(
      Array.from({ length: distinctCount }, (_, i) =>
        postSignedLead(
          instance.baseUrl,
          {
            fullName: `Lead Operator ${i + 1}`,
            email: `ops-${i + 1}@enterprise-${i + 1}.com`,
            company: `Enterprise Co ${i + 1}`,
            employeesCount: 80 + i,
            budgetUsd: 5500 + i * 100,
            source: 'website_form',
            message: `Need n8n + HubSpot lead sync workflow urgently for team #${i + 1}.`,
          },
          `chaos_distinct_${String(i + 1).padStart(3, '0')}`,
        ),
      ),
    );
    const p1DurationMs = Math.round(performance.now() - p1Start);
    const p1Latencies = p1Results.map((r) => r.latencyMs).sort((a, b) => a - b);
    const p1Status500 = p1Results.filter((r) => r.status >= 500).length;

    assert.equal(p1Status500, 0, 'Expected ZERO 5xx responses during concurrent distinct burst');
    assert.equal(
      p1Results.filter((r) => r.status === 200 && r.body.status === 'processed').length,
      distinctCount,
      'Expected all distinct leads processed cleanly',
    );
    assert.equal(realCrm.recordsByEmail.size, distinctCount);

    // Phase 2: 25 concurrent identical duplicate bursts (same X-Idempotency-Key)
    const burstSize = 25;
    const crmCallsBeforeBurst = crmCallCount;
    const burstLead = {
      fullName: 'Burst Duplicate Lead',
      email: 'burst@acme-freight.com',
      company: 'Acme Freight',
      employeesCount: 150,
      budgetUsd: 9000,
      source: 'linkedin_inbound',
      message: 'Urgent HubSpot CRM automation needed ASAP.',
    };
    const p2Results = await Promise.all(
      Array.from({ length: burstSize }, () =>
        postSignedLead(instance.baseUrl, burstLead, 'chaos_duplicate_burst_key'),
      ),
    );
    const p2Status500 = p2Results.filter((r) => r.status >= 500).length;
    const p2Processed = p2Results.filter(
      (r) => r.status === 200 && r.body.status === 'processed',
    ).length;
    const p2InProgress = p2Results.filter((r) => r.status === 429).length;
    const p2CachedDup = p2Results.filter(
      (r) => r.status === 200 && r.body.status === 'duplicate',
    ).length;

    assert.equal(p2Status500, 0, 'Expected ZERO 5xx responses during duplicate burst');
    assert.equal(p2Processed, 1, 'Expected EXACTLY ONE request to win single-flight lock');
    assert.equal(
      p2Processed + p2InProgress + p2CachedDup,
      burstSize,
      'Every duplicate burst call must be processed, 429 in-progress, or 200 cached duplicate',
    );
    assert.equal(
      crmCallCount - crmCallsBeforeBurst,
      1,
      'CRM must be called EXACTLY ONCE across 25 concurrent duplicates',
    );

    const followUpDup = await postSignedLead(
      instance.baseUrl,
      burstLead,
      'chaos_duplicate_burst_key',
    );
    assert.equal(followUpDup.status, 200);
    assert.equal(followUpDup.body.status, 'duplicate');
    assert.equal(followUpDup.body.duplicate, true);

    // Phase 3: Outage -> ACID DLQ -> Process Restart -> 3x Concurrent Double-Replay Attack
    crmMode = 'outage_503';
    const outageLeads = Array.from({ length: 5 }, (_, i) => ({
      key: `chaos_outage_lead_${i + 1}`,
      payload: {
        fullName: `Outage Lead ${i + 1}`,
        email: `outage-${i + 1}@recovery-test.io`,
        company: `Recovery Org ${i + 1}`,
        employeesCount: 60,
        budgetUsd: 6000,
        source: 'partner_referral',
        message: 'Urgent HubSpot CRM workflow needed this week.',
      },
    }));

    for (const item of outageLeads) {
      const res = await postSignedLead(instance.baseUrl, item.payload, item.key);
      assert.equal(res.status, 202);
      assert.equal(res.body.status, 'dlq_queued');
    }

    crmMode = 'permanent_422';
    const permRes = await postSignedLead(
      instance.baseUrl,
      {
        fullName: 'Permanent Failure Lead',
        email: 'perm@badschema.io',
        company: 'BadSchema LLC',
        source: 'website_form',
        message: 'Testing permanent 4xx HubSpot rejection handling.',
      },
      'chaos_permanent_422_key',
    );
    assert.equal(permRes.status, 202);
    assert.equal(permRes.body.attempts, 1, 'Permanent 4xx must NOT waste retry attempts');

    // Simulate full worker process restart (close server + SQLite DB, open fresh instance)
    await instance.close();
    instance = await startInstance();

    // Verify idempotency survived process restart
    const postRestartCached = await postSignedLead(
      instance.baseUrl,
      burstLead,
      'chaos_duplicate_burst_key',
    );
    assert.equal(postRestartCached.status, 200);
    assert.equal(postRestartCached.body.status, 'duplicate');
    assert.equal(postRestartCached.body.crmRecordId, followUpDup.body.crmRecordId);

    // Recover CRM and fire 3 concurrent POST /dlq/replay requests simultaneously
    crmMode = 'healthy';
    const crmCallsBeforeReplay = crmCallCount;
    const concurrentReplays = await Promise.all(
      Array.from({ length: 3 }, async () => {
        const res = await fetch(`${instance.baseUrl}/dlq/replay`, {
          method: 'POST',
          headers: {
            authorization: `Bearer ${adminApiKey}`,
            'content-type': 'application/json',
          },
          body: JSON.stringify({}),
        });
        assert.equal(res.status, 200);
        return (await res.json()) as {
          attempted: number;
          replayedIds: string[];
          skippedPermanent: number;
          stillFailing: Array<{ id: string; error: string }>;
        };
      }),
    );

    const totalReplayed = concurrentReplays.reduce((sum, r) => sum + r.replayedIds.length, 0);
    const totalAttempted = concurrentReplays.reduce((sum, r) => sum + r.attempted, 0);
    assert.equal(totalReplayed, 5, 'Expected all 5 transient DLQ leads replayed');
    assert.equal(totalAttempted, 5, 'Concurrent replays must NEVER double-claim entries');
    assert.equal(
      crmCallCount - crmCallsBeforeReplay,
      5,
      'CRM must receive EXACTLY 5 replay calls (zero double-replay)',
    );
    assert.ok(
      concurrentReplays.some((r) => r.skippedPermanent === 1),
      'Permanent 4xx entry must be skipped by default',
    );

    // Verify duplicate webhook after recovery returns the real recovered crmRecordId
    const recoveredDup = await postSignedLead(
      instance.baseUrl,
      outageLeads[0]!.payload,
      outageLeads[0]!.key,
    );
    assert.equal(recoveredDup.status, 200);
    assert.equal(recoveredDup.body.status, 'duplicate');
    assert.ok(
      typeof recoveredDup.body.crmRecordId === 'string' &&
        recoveredDup.body.crmRecordId.startsWith('hs_contact_'),
      'Duplicate webhook after DLQ replay must return the real recovered CRM record ID',
    );

    console.log('=== Chaos & Concurrency Benchmark (SQLite WAL + HMAC + ACID DLQ) ===');
    console.log(
      JSON.stringify(
        {
          phase1_concurrentDistinctLeads: {
            sent: distinctCount,
            processed200: distinctCount,
            errors5xx: p1Status500,
            uniqueCrmRecords: distinctCount,
            totalMs: p1DurationMs,
            p50LatencyMs: percentile(p1Latencies, 50),
            p95LatencyMs: percentile(p1Latencies, 95),
          },
          phase2_concurrentDuplicateBurst: {
            sent: burstSize,
            winnersProcessed: p2Processed,
            inFlightLocked429: p2InProgress,
            cachedDuplicates200: p2CachedDup,
            errors5xx: p2Status500,
            crmWritesExecuted: 1,
          },
          phase3_restartAndConcurrentReplayAttack: {
            transientQueued: 5,
            permanentQueued: 1,
            restartIdempotencyPreserved: true,
            concurrentReplayRequests: 3,
            totalCrmReplayWrites: crmCallCount - crmCallsBeforeReplay,
            permanentSkippedByDefault: true,
            postRecoveryDuplicateReturnsRealCrmId: recoveredDup.body.crmRecordId,
          },
        },
        null,
        2,
      ),
    );
  } finally {
    await instance.close();
    rmSync(tempDir, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error('Chaos benchmark FAILED:', err);
  process.exit(1);
});
