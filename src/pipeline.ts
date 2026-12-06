import {
  type CrmDestination,
  type SlackNotifier,
} from './crm.js';
import type { LeadEnricher } from './enrichment.js';
import {
  hashLeadPayload,
  IdempotencyConflictError,
  IdempotencyInProgressError,
  type IdempotencyStore,
  resolveIdempotencyKey,
} from './idempotency.js';
import {
  type DeadLetterEntry,
  DeadLetterQueue,
  PermanentDeliveryError,
  RetryExhaustedError,
  withRetry,
} from './retry-dlq.js';
import {
  InboundLeadSchema,
  type ProcessedLeadResult,
  ProcessedLeadResultSchema,
} from './schemas.js';
import type { LeadScorer } from './scorer.js';

export interface PipelineDependencies {
  idempotencyStore: IdempotencyStore;
  enricher: LeadEnricher;
  scorer: LeadScorer;
  crm: CrmDestination;
  slack: SlackNotifier;
  dlq: DeadLetterQueue;
  maxAttempts?: number;
  baseDelayMs?: number;
  sleepFn?: (ms: number) => Promise<void>;
}

/**
 * Executes validation, idempotency protection, enrichment, AI scoring,
 * CRM/Slack delivery with retries, and dead-letter capture on exhaustion.
 */
export class LeadQualificationPipeline {
  private readonly maxAttempts: number;
  private readonly baseDelayMs: number;

  constructor(private readonly deps: PipelineDependencies) {
    this.maxAttempts = deps.maxAttempts ?? 3;
    this.baseDelayMs = deps.baseDelayMs ?? 100;
  }

  async process(rawPayload: unknown, headerIdempotencyKey?: string): Promise<ProcessedLeadResult> {
    const lead = InboundLeadSchema.parse(rawPayload);
    const idempotencyKey = resolveIdempotencyKey(lead, headerIdempotencyKey);
    const payloadHash = hashLeadPayload(lead);

    const existing = await this.deps.idempotencyStore.get(idempotencyKey);
    if (existing) {
      if (existing.payloadHash !== payloadHash) {
        throw new IdempotencyConflictError(
          `Idempotency key "${idempotencyKey}" already used for a different lead payload`,
        );
      }
      return {
        ...existing.result,
        status: 'duplicate',
        duplicate: true,
      };
    }

    const locked = await this.deps.idempotencyStore.acquireLock(idempotencyKey);
    if (!locked) {
      throw new IdempotencyInProgressError(`Lead with key "${idempotencyKey}" is currently being processed`);
    }

    try {
      const enrichment = await this.deps.enricher.enrich(lead);
      const qualification = await this.deps.scorer.score(lead, enrichment);

      let crmRecordId: string | null = null;
      let slackNotified = false;
      let attempts = 0;
      let dlqEntryId: string | null = null;
      let status: ProcessedLeadResult['status'] = 'processed';

      try {
        const retryOutcome = await withRetry(
          async () => {
            const crmResult = await this.deps.crm.upsertLead(lead, enrichment, qualification);
            let notified = false;
            if (qualification.tier === 'hot') {
              notified = await this.deps.slack.notifyHotLead(lead, qualification, crmResult.recordId);
            }
            return { crmRecordId: crmResult.recordId, notified };
          },
          {
            maxAttempts: this.maxAttempts,
            baseDelayMs: this.baseDelayMs,
            ...(this.deps.sleepFn ? { sleepFn: this.deps.sleepFn } : {}),
          },
        );
        crmRecordId = retryOutcome.value.crmRecordId;
        slackNotified = retryOutcome.value.notified;
        attempts = retryOutcome.attempts;
      } catch (err) {
        const exhausted = err instanceof RetryExhaustedError ? err : new RetryExhaustedError(err as Error, 1);
        attempts = exhausted.attempts;
        status = 'dlq_queued';
        const errorType =
          exhausted.lastError instanceof PermanentDeliveryError ? 'permanent' : 'transient_exhausted';
        const dlqEntry = await this.deps.dlq.enqueue({
          idempotencyKey,
          errorType,
          errorMessage: exhausted.lastError.message,
          attempts,
          lead,
          enrichment,
          qualification,
        });
        dlqEntryId = dlqEntry.id;
      }

      const result = ProcessedLeadResultSchema.parse({
        status,
        idempotencyKey,
        duplicate: false,
        lead,
        enrichment,
        qualification,
        crmRecordId,
        slackNotified,
        attempts,
        dlqEntryId,
        processedAt: new Date().toISOString(),
      });

      await this.deps.idempotencyStore.save({
        key: idempotencyKey,
        payloadHash,
        createdAt: result.processedAt,
        result,
      });

      return result;
    } finally {
      await this.deps.idempotencyStore.releaseLock(idempotencyKey);
    }
  }

  async replayDeadLetters(): Promise<{
    attempted: number;
    replayedIds: string[];
    stillFailing: Array<{ id: string; error: string }>;
  }> {
    const pending = (await this.deps.dlq.list()).filter((item) => item.status === 'pending');
    const replayedIds = new Set<string>();
    const stillFailing: Array<{ id: string; error: string }> = [];

    for (const entry of pending) {
      const ok = await this.tryReplayEntry(entry, stillFailing);
      if (ok) {
        replayedIds.add(entry.id);
      }
    }

    await this.deps.dlq.markReplayed(replayedIds);
    return {
      attempted: pending.length,
      replayedIds: Array.from(replayedIds),
      stillFailing,
    };
  }

  private async tryReplayEntry(
    entry: DeadLetterEntry,
    stillFailing: Array<{ id: string; error: string }>,
  ): Promise<boolean> {
    try {
      const crmRes = await this.deps.crm.upsertLead(entry.lead, entry.enrichment, entry.qualification);
      if (entry.qualification.tier === 'hot') {
        await this.deps.slack.notifyHotLead(entry.lead, entry.qualification, crmRes.recordId);
      }
      return true;
    } catch (err) {
      stillFailing.push({
        id: entry.id,
        error: err instanceof Error ? err.message : String(err),
      });
      return false;
    }
  }
}
