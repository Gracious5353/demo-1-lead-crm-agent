import type { CrmDestination, SlackNotifier } from './crm.js';
import type { LeadEnricher } from './enrichment.js';
import type { NotificationMode } from './env.js';
import {
  hashLeadPayload,
  IdempotencyConflictError,
  IdempotencyInProgressError,
  type IdempotencyStore,
  resolveIdempotencyKey,
} from './idempotency.js';
import { noopLogger, type StructuredLogger, type WorkerMetrics } from './observability.js';
import {
  type DeadLetterEntry,
  type DlqStore,
  PermanentDeliveryError,
  RetryExhaustedError,
  withRetry,
} from './retry-dlq.js';
import {
  type CrmAction,
  InboundLeadSchema,
  type ProcessedLeadResult,
  ProcessedLeadResultSchema,
  type SlackStatus,
} from './schemas.js';
import type { LeadScorer } from './scorer.js';

export interface PipelineDependencies {
  idempotencyStore: IdempotencyStore;
  enricher: LeadEnricher;
  scorer: LeadScorer;
  crm: CrmDestination;
  slack?: SlackNotifier;
  dlq: DlqStore;
  notificationMode?: NotificationMode;
  maxAttempts?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  slackMaxAttempts?: number;
  sleepFn?: (ms: number) => Promise<void>;
  randomFn?: () => number;
  logger?: StructuredLogger;
  metrics?: WorkerMetrics;
}

export interface ProcessLeadOptions {
  notificationMode?: NotificationMode;
  requestId?: string;
}

export interface ReplayDeadLettersOptions {
  includePermanent?: boolean;
  limit?: number;
  notificationMode?: NotificationMode;
}

export interface ReplayDeadLettersSummary {
  attempted: number;
  replayedIds: string[];
  skippedPermanent: number;
  stillFailing: Array<{ id: string; error: string }>;
}

/**
 * Executes validation, atomic single-flight idempotency, enrichment, AI scoring,
 * decoupled CRM upsert (with jittered retries + ACID DLQ), and best-effort Slack alerting.
 */
export class LeadQualificationPipeline {
  private readonly maxAttempts: number;
  private readonly baseDelayMs: number;
  private readonly maxDelayMs: number;
  private readonly slackMaxAttempts: number;
  private readonly defaultNotificationMode: NotificationMode;
  private readonly logger: StructuredLogger;

  constructor(private readonly deps: PipelineDependencies) {
    this.maxAttempts = deps.maxAttempts ?? 3;
    this.baseDelayMs = deps.baseDelayMs ?? 100;
    this.maxDelayMs = deps.maxDelayMs ?? 10_000;
    this.slackMaxAttempts = deps.slackMaxAttempts ?? 2;
    this.defaultNotificationMode = deps.notificationMode ?? 'worker';
    this.logger = deps.logger ?? noopLogger;
  }

  async process(
    rawPayload: unknown,
    headerIdempotencyKey?: string,
    options: ProcessLeadOptions = {},
  ): Promise<ProcessedLeadResult> {
    const startedAtMs = Date.now();
    const lead = InboundLeadSchema.parse(rawPayload);
    const idempotencyKey = resolveIdempotencyKey(lead, headerIdempotencyKey);
    const payloadHash = hashLeadPayload(lead);
    const notificationMode = options.notificationMode ?? this.defaultNotificationMode;

    const acquired = await this.deps.idempotencyStore.acquireOrGet(idempotencyKey, payloadHash);
    if (acquired.kind === 'conflict') {
      throw new IdempotencyConflictError(
        `Idempotency key "${idempotencyKey}" already used for a different lead payload`,
      );
    }
    if (acquired.kind === 'cached') {
      const duplicateResult: ProcessedLeadResult = {
        ...acquired.record.result,
        status: 'duplicate',
        duplicate: true,
      };
      this.deps.metrics?.recordLeadOutcome(
        duplicateResult.status,
        duplicateResult.qualification.tier,
        duplicateResult.scoredBy,
      );
      this.logger.info('lead_duplicate_returned', {
        requestId: options.requestId,
        idempotencyKey,
        crmRecordId: duplicateResult.crmRecordId,
        durationMs: Date.now() - startedAtMs,
      });
      return duplicateResult;
    }
    if (acquired.kind === 'in_progress') {
      throw new IdempotencyInProgressError(
        `Lead with key "${idempotencyKey}" is currently being processed`,
        acquired.lockedUntil,
      );
    }

    const { lockToken } = acquired;
    let completed = false;

    try {
      const enrichment = await this.deps.enricher.enrich(lead);
      const scoreOutcome = await this.deps.scorer.score(lead, enrichment);
      const { qualification, scoredBy, fallbackReason } = scoreOutcome;

      let crmRecordId: string | null = null;
      let crmAction: CrmAction = 'none';
      let attempts = 0;
      let dlqEntryId: string | null = null;
      let status: ProcessedLeadResult['status'] = 'processed';

      // Step 1: CRM delivery ONLY inside retry closure (never bundled with Slack!)
      try {
        const crmRetry = await withRetry(
          () => this.deps.crm.upsertLead(lead, enrichment, qualification),
          {
            maxAttempts: this.maxAttempts,
            baseDelayMs: this.baseDelayMs,
            maxDelayMs: this.maxDelayMs,
            ...(this.deps.sleepFn ? { sleepFn: this.deps.sleepFn } : {}),
            ...(this.deps.randomFn ? { randomFn: this.deps.randomFn } : {}),
          },
        );
        crmRecordId = crmRetry.value.recordId;
        crmAction = crmRetry.value.action;
        attempts = crmRetry.attempts;
        this.deps.metrics?.recordCrmUpsert('success');
      } catch (err) {
        const exhausted =
          err instanceof RetryExhaustedError
            ? err
            : new RetryExhaustedError(err instanceof Error ? err : new Error(String(err)), 1);
        attempts = exhausted.attempts;
        status = 'dlq_queued';
        const errorType =
          exhausted.lastError instanceof PermanentDeliveryError
            ? 'permanent'
            : 'transient_exhausted';

        this.deps.metrics?.recordCrmUpsert(
          errorType === 'permanent' ? 'permanent_error' : 'transient_error',
        );
        this.deps.metrics?.recordDlqEnqueued(errorType);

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

        this.logger.warn('lead_enqueued_dlq', {
          requestId: options.requestId,
          idempotencyKey,
          dlqEntryId,
          errorType,
          attempts,
          error: exhausted.lastError.message,
        });
      }

      // Step 2: Decoupled Slack notification (only after CRM succeeds; failures NEVER re-run CRM or DLQ)
      let slackStatus: SlackStatus = 'skipped';
      let slackNotified = false;
      let slackWarning: string | undefined;

      if (
        status === 'processed' &&
        crmRecordId !== null &&
        qualification.tier === 'hot' &&
        notificationMode === 'worker' &&
        this.deps.slack
      ) {
        const slackOutcome = await this.attemptBestEffortSlack(
          lead,
          qualification,
          crmRecordId,
          idempotencyKey,
          options.requestId,
        );
        slackStatus = slackOutcome.slackStatus;
        slackNotified = slackOutcome.slackNotified;
        slackWarning = slackOutcome.slackWarning;
      }

      this.deps.metrics?.recordSlackNotification(slackStatus);

      const result = ProcessedLeadResultSchema.parse({
        status,
        idempotencyKey,
        duplicate: false,
        lead,
        enrichment,
        qualification,
        scoredBy,
        ...(fallbackReason ? { fallbackReason } : {}),
        crmRecordId,
        crmAction,
        slackNotified,
        slackStatus,
        ...(slackWarning ? { slackWarning } : {}),
        attempts,
        dlqEntryId,
        processedAt: new Date().toISOString(),
      });

      await this.deps.idempotencyStore.complete(idempotencyKey, lockToken, {
        key: idempotencyKey,
        payloadHash,
        createdAt: result.processedAt,
        expiresAt: result.processedAt,
        result,
      });
      completed = true;

      this.deps.metrics?.recordLeadOutcome(result.status, qualification.tier, scoredBy);
      this.logger.info('lead_processed', {
        requestId: options.requestId,
        idempotencyKey,
        status: result.status,
        scoredBy,
        tier: qualification.tier,
        score: qualification.score,
        crmRecordId,
        crmAction,
        slackStatus,
        attempts,
        durationMs: Date.now() - startedAtMs,
      });

      return result;
    } finally {
      if (!completed) {
        await this.deps.idempotencyStore.releaseLock(idempotencyKey, lockToken);
      }
    }
  }

  private async attemptBestEffortSlack(
    lead: ProcessedLeadResult['lead'],
    qualification: ProcessedLeadResult['qualification'],
    crmRecordId: string,
    idempotencyKey: string,
    requestId?: string,
  ): Promise<{ slackStatus: SlackStatus; slackNotified: boolean; slackWarning?: string }> {
    if (!this.deps.slack) {
      return { slackStatus: 'skipped', slackNotified: false };
    }
    try {
      const outcome = await withRetry(
        () => this.deps.slack!.notifyHotLead(lead, qualification, crmRecordId),
        {
          maxAttempts: this.slackMaxAttempts,
          baseDelayMs: this.baseDelayMs,
          maxDelayMs: this.maxDelayMs,
          ...(this.deps.sleepFn ? { sleepFn: this.deps.sleepFn } : {}),
          ...(this.deps.randomFn ? { randomFn: this.deps.randomFn } : {}),
        },
      );
      return outcome.value
        ? { slackStatus: 'sent', slackNotified: true }
        : { slackStatus: 'skipped', slackNotified: false };
    } catch (err) {
      const reason =
        err instanceof RetryExhaustedError
          ? err.lastError.message
          : err instanceof Error
            ? err.message
            : String(err);
      this.logger.warn('slack_notification_failed', {
        requestId,
        idempotencyKey,
        crmRecordId,
        error: reason,
      });
      return {
        slackStatus: 'failed',
        slackNotified: false,
        slackWarning: `CRM synced (${crmRecordId}) but Slack alert failed: ${reason}`,
      };
    }
  }

  /**
   * Concurrency-safe DLQ replay:
   * - Atomically leases unclaimed pending entries so concurrent replay calls never double-replay.
   * - Skips `permanent` 4xx entries unless `includePermanent: true` is explicitly passed.
   * - Marks each entry replayed immediately inside the loop and updates the idempotency record
   *   so subsequent duplicate webhooks return the real recovered `crmRecordId`.
   */
  async replayDeadLetters(
    options: ReplayDeadLettersOptions = {},
  ): Promise<ReplayDeadLettersSummary> {
    const includePermanent = options.includePermanent ?? false;
    const notificationMode = options.notificationMode ?? this.defaultNotificationMode;

    const batch = await this.deps.dlq.claimPendingForReplay({
      includePermanent,
      ...(options.limit !== undefined ? { limit: options.limit } : {}),
    });

    const replayedIds: string[] = [];
    const stillFailing: Array<{ id: string; error: string }> = [];

    for (const entry of batch.entries) {
      const replayed = await this.replaySingleEntry(
        entry,
        batch.lockToken,
        notificationMode,
        stillFailing,
      );
      if (replayed) {
        replayedIds.push(entry.id);
      }
    }

    this.deps.metrics?.recordDlqReplay(replayedIds.length, stillFailing.length);
    this.logger.info('dlq_replay_completed', {
      attempted: batch.entries.length,
      replayedCount: replayedIds.length,
      skippedPermanent: batch.skippedPermanent,
      failedCount: stillFailing.length,
    });

    return {
      attempted: batch.entries.length,
      replayedIds,
      skippedPermanent: batch.skippedPermanent,
      stillFailing,
    };
  }

  private async replaySingleEntry(
    entry: DeadLetterEntry,
    lockToken: string,
    notificationMode: NotificationMode,
    stillFailing: Array<{ id: string; error: string }>,
  ): Promise<boolean> {
    try {
      const crmRes = await this.deps.crm.upsertLead(
        entry.lead,
        entry.enrichment,
        entry.qualification,
      );

      // Mark durably replayed immediately after CRM succeeds (crash-safe per entry!)
      await this.deps.dlq.markReplayed(entry.id, lockToken, crmRes.recordId);

      // Best-effort Slack alert decoupled from CRM replay durability
      let slackStatus: SlackStatus = 'skipped';
      let slackNotified = false;
      let slackWarning: string | undefined;

      if (
        entry.qualification.tier === 'hot' &&
        notificationMode === 'worker' &&
        this.deps.slack
      ) {
        const slackOutcome = await this.attemptBestEffortSlack(
          entry.lead,
          entry.qualification,
          crmRes.recordId,
          entry.idempotencyKey,
        );
        slackStatus = slackOutcome.slackStatus;
        slackNotified = slackOutcome.slackNotified;
        slackWarning = slackOutcome.slackWarning;
      }

      // Refresh cached idempotency record so subsequent duplicate webhooks return the real crmRecordId
      const cached = await this.deps.idempotencyStore.get(entry.idempotencyKey);
      if (cached) {
        const updatedResult: ProcessedLeadResult = {
          ...cached.result,
          status: 'processed',
          crmRecordId: crmRes.recordId,
          crmAction: crmRes.action,
          slackNotified,
          slackStatus,
          ...(slackWarning ? { slackWarning } : {}),
          processedAt: new Date().toISOString(),
        };
        await this.deps.idempotencyStore.updateResult(entry.idempotencyKey, updatedResult);
      }

      return true;
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      await this.deps.dlq.releaseReplayClaim(entry.id, lockToken, message);
      stillFailing.push({ id: entry.id, error: message });
      return false;
    }
  }
}
