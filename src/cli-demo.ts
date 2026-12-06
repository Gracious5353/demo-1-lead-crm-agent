import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { InMemoryCrmDestination, InMemorySlackNotifier, type CrmDestination } from './crm.js';
import { HybridLeadEnricher } from './enrichment.js';
import { LeadQualificationPipeline } from './pipeline.js';
import { TransientDeliveryError } from './retry-dlq.js';
import { DeterministicRuleScorer } from './scorer.js';
import { SqliteStorage } from './storage-sqlite.js';

async function main(): Promise<void> {
  const tempDir = mkdtempSync(path.join(tmpdir(), 'lead-demo-'));
  const dbPath = path.join(tempDir, 'lead-worker.sqlite');
  let storage = new SqliteStorage({ dbPath });

  try {
    const realCrm = new InMemoryCrmDestination();
    const slack = new InMemorySlackNotifier();

    let simulateOutage = false;
    const flakyCrm: CrmDestination = {
      async upsertLead(lead, enrichment, qualification) {
        if (simulateOutage) {
          throw new TransientDeliveryError('Simulated HubSpot 503 outage', 503);
        }
        return realCrm.upsertLead(lead, enrichment, qualification);
      },
    };

    const buildPipeline = (activeStorage: SqliteStorage) =>
      new LeadQualificationPipeline({
        idempotencyStore: activeStorage.idempotencyStore,
        enricher: new HybridLeadEnricher(),
        scorer: new DeterministicRuleScorer(),
        crm: flakyCrm,
        slack,
        dlq: activeStorage.dlqStore,
        maxAttempts: 3,
        baseDelayMs: 10,
      });

    let pipeline = buildPipeline(storage);

    const lead1 = {
      fullName: 'Maya Chen',
      email: 'maya@northstarfreight.com',
      company: 'Northstar Freight Ops',
      role: 'VP of Revenue Operations',
      employeesCount: 85,
      budgetUsd: 6500,
      source: 'linkedin_inbound',
      message: 'Need n8n + HubSpot lead routing and AI qualification this week.',
    };

    console.log('1) Processing hot inbound lead (ACID SQLite WAL)...');
    const r1 = await pipeline.process(lead1, 'req_demo_001');
    console.log({
      status: r1.status,
      scoredBy: r1.scoredBy,
      score: r1.qualification.score,
      confidence: r1.qualification.confidence,
      tier: r1.qualification.tier,
      crmRecordId: r1.crmRecordId,
      crmAction: r1.crmAction,
      slackStatus: r1.slackStatus,
    });

    console.log('\n2) Re-sending duplicate webhook (same X-Idempotency-Key)...');
    const r2 = await pipeline.process(lead1, 'req_demo_001');
    console.log({
      status: r2.status,
      duplicate: r2.duplicate,
      crmRecordId: r2.crmRecordId,
      crmRecordCount: realCrm.recordsByEmail.size,
    });

    console.log('\n3) Simulating HubSpot 503 outage -> jittered retries -> ACID DLQ...');
    simulateOutage = true;
    const lead2 = {
      fullName: 'Daniel Ortiz',
      email: 'daniel@apexbuild.io',
      company: 'Apex Build Partners',
      employeesCount: 40,
      budgetUsd: 3500,
      source: 'website_form',
      message: 'Looking for CRM workflow automation urgent before Monday.',
    };
    const r3 = await pipeline.process(lead2, 'req_demo_outage_002');
    console.log({
      status: r3.status,
      attempts: r3.attempts,
      dlqEntryId: r3.dlqEntryId,
      crmRecordId: r3.crmRecordId,
    });

    console.log('\n4) Simulating worker restart -> reopening SQLite WAL -> replaying DLQ...');
    storage.close();
    storage = new SqliteStorage({ dbPath });
    pipeline = buildPipeline(storage);

    simulateOutage = false;
    const replay = await pipeline.replayDeadLetters();
    const postReplayDup = await pipeline.process(lead2, 'req_demo_outage_002');
    console.log({
      replay,
      crmRecordCountAfterReplay: realCrm.recordsByEmail.size,
      duplicateAfterRecovery: {
        status: postReplayDup.status,
        crmRecordId: postReplayDup.crmRecordId,
      },
    });
  } finally {
    storage.close();
    rmSync(tempDir, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
