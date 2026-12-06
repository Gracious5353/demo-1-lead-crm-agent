import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { InMemoryCrmDestination, InMemorySlackNotifier, type CrmDestination } from './crm.js';
import { HybridLeadEnricher } from './enrichment.js';
import { InMemoryIdempotencyStore } from './idempotency.js';
import { LeadQualificationPipeline } from './pipeline.js';
import { DeadLetterQueue, TransientDeliveryError } from './retry-dlq.js';
import { DeterministicRuleScorer } from './scorer.js';

async function main(): Promise<void> {
  const tempDir = mkdtempSync(path.join(tmpdir(), 'lead-demo-'));
  try {
    const dlq = new DeadLetterQueue(path.join(tempDir, 'dlq.jsonl'));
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

    const pipeline = new LeadQualificationPipeline({
      idempotencyStore: new InMemoryIdempotencyStore(),
      enricher: new HybridLeadEnricher(),
      scorer: new DeterministicRuleScorer(),
      crm: flakyCrm,
      slack,
      dlq,
      maxAttempts: 3,
      baseDelayMs: 10,
    });

    const lead1 = {
      fullName: 'Maya Chen',
      email: 'maya@northstarfreight.com',
      company: 'Northstar Freight Ops',
      employeesCount: 85,
      budgetUsd: 6500,
      source: 'linkedin_inbound',
      message: 'Need n8n + HubSpot lead routing and AI qualification this week.',
    };

    console.log('1) Processing hot inbound lead...');
    const r1 = await pipeline.process(lead1, 'req_demo_001');
    console.log({ status: r1.status, score: r1.qualification.score, tier: r1.qualification.tier, crmRecordId: r1.crmRecordId, slackNotified: r1.slackNotified });

    console.log('\n2) Re-sending duplicate webhook (same idempotency key)...');
    const r2 = await pipeline.process(lead1, 'req_demo_001');
    console.log({ status: r2.status, duplicate: r2.duplicate, crmRecordCount: realCrm.recordsByEmail.size });

    console.log('\n3) Simulating HubSpot 503 outage -> retries -> DLQ -> recovery replay...');
    simulateOutage = true;
    const r3 = await pipeline.process({
      fullName: 'Daniel Ortiz',
      email: 'daniel@apexbuild.io',
      company: 'Apex Build Partners',
      employeesCount: 40,
      budgetUsd: 3500,
      source: 'website_form',
      message: 'Looking for CRM workflow automation urgent before Monday.',
    });
    console.log({ status: r3.status, attempts: r3.attempts, dlqEntryId: r3.dlqEntryId });

    simulateOutage = false;
    const replay = await pipeline.replayDeadLetters();
    console.log({ replay, crmRecordCountAfterReplay: realCrm.recordsByEmail.size });
  } finally {
    rmSync(tempDir, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
