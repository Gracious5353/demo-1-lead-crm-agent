import { randomUUID } from 'node:crypto';
import type { CompanyEnrichment, InboundLead, LeadQualification } from './schemas.js';

export class TransientDeliveryError extends Error {
  constructor(
    message: string,
    public readonly statusCode?: number,
    public readonly retryAfterMs?: number,
  ) {
    super(message);
    this.name = 'TransientDeliveryError';
  }
}

export class PermanentDeliveryError extends Error {
  constructor(
    message: string,
    public readonly statusCode?: number,
  ) {
    super(message);
    this.name = 'PermanentDeliveryError';
  }
}

/**
 * Parses an HTTP `Retry-After` header value (either delay-seconds or HTTP-date)
 * into a bounded millisecond duration.
 */
export function parseRetryAfterMs(
  headerValue: string | null | undefined,
  nowMs: number = Date.now(),
  maxCapMs: number = 30_000,
): number | undefined {
  if (!headerValue) return undefined;
  const trimmed = headerValue.trim();
  if (!trimmed) return undefined;

  if (/^\d+(\.\d+)?$/.test(trimmed)) {
    const seconds = Number(trimmed);
    if (Number.isFinite(seconds) && seconds >= 0) {
      return Math.min(maxCapMs, Math.round(seconds * 1000));
    }
    return undefined;
  }

  const parsedDateMs = Date.parse(trimmed);
  if (Number.isFinite(parsedDateMs)) {
    const deltaMs = Math.max(0, parsedDateMs - nowMs);
    return Math.min(maxCapMs, deltaMs);
  }
  return undefined;
}

export interface RetryOptions {
  maxAttempts: number;
  baseDelayMs: number;
  maxDelayMs?: number;
  sleepFn?: (ms: number) => Promise<void>;
  randomFn?: () => number;
}

export interface RetryResult<T> {
  value: T;
  attempts: number;
}

export class RetryExhaustedError extends Error {
  constructor(
    public readonly lastError: Error,
    public readonly attempts: number,
  ) {
    super(`Exhausted ${attempts} attempt(s): ${lastError.message}`);
    this.name = 'RetryExhaustedError';
  }
}

const defaultSleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Retries transient errors with bounded exponential backoff + full jitter,
 * honoring upstream HTTP `Retry-After` hints on 429/503 responses.
 * Stops immediately without retrying on PermanentDeliveryError.
 */
export async function withRetry<T>(
  fn: (attempt: number) => Promise<T>,
  options: RetryOptions,
): Promise<RetryResult<T>> {
  const sleep = options.sleepFn ?? defaultSleep;
  const random = options.randomFn ?? Math.random;
  const maxDelayMs = options.maxDelayMs ?? 10_000;
  let lastError: Error = new Error('Unknown delivery failure');

  for (let attempt = 1; attempt <= options.maxAttempts; attempt++) {
    try {
      const value = await fn(attempt);
      return { value, attempts: attempt };
    } catch (err) {
      lastError = err instanceof Error ? err : new Error(String(err));
      if (err instanceof PermanentDeliveryError || attempt === options.maxAttempts) {
        throw new RetryExhaustedError(lastError, attempt);
      }

      let delayMs: number;
      if (err instanceof TransientDeliveryError && err.retryAfterMs !== undefined) {
        delayMs = Math.min(maxDelayMs, Math.max(0, err.retryAfterMs));
      } else {
        const expCap = Math.min(maxDelayMs, options.baseDelayMs * 2 ** (attempt - 1));
        delayMs = Math.floor(random() * expCap);
      }
      await sleep(delayMs);
    }
  }

  throw new RetryExhaustedError(lastError, options.maxAttempts);
}

export interface DeadLetterEntry {
  id: string;
  idempotencyKey: string;
  failedAt: string;
  errorType: 'transient_exhausted' | 'permanent';
  errorMessage: string;
  attempts: number;
  status: 'pending' | 'replaying' | 'replayed';
  replayedAt?: string;
  lastReplayError?: string;
  crmRecordId?: string;
  lead: InboundLead;
  enrichment: CompanyEnrichment;
  qualification: LeadQualification;
}

export interface DlqListFilter {
  status?: DeadLetterEntry['status'];
  errorType?: DeadLetterEntry['errorType'];
}

export interface ClaimReplayOptions {
  includePermanent?: boolean;
  lockTtlMs?: number;
  limit?: number;
}

export interface ClaimedReplayBatch {
  lockToken: string;
  entries: DeadLetterEntry[];
  skippedPermanent: number;
}

/**
 * Concurrency-safe Dead-Letter Queue store interface (implemented by SQLite WAL and In-Memory;
 * designed for drop-in Postgres/SQS replacement).
 */
export interface DlqStore {
  enqueue(
    entry: Omit<DeadLetterEntry, 'id' | 'failedAt' | 'status' | 'replayedAt' | 'lastReplayError' | 'crmRecordId'>,
  ): Promise<DeadLetterEntry>;
  list(filter?: DlqListFilter): Promise<DeadLetterEntry[]>;
  countPending(): Promise<number>;
  claimPendingForReplay(options?: ClaimReplayOptions): Promise<ClaimedReplayBatch>;
  markReplayed(id: string, lockToken: string, crmRecordId: string): Promise<void>;
  releaseReplayClaim(id: string, lockToken: string, errorMessage: string): Promise<void>;
}

interface InternalDlqRow {
  entry: DeadLetterEntry;
  replayLockToken: string | null;
  replayLockedUntilMs: number | null;
}

/**
 * Concurrency-safe in-memory DLQ store for unit tests.
 */
export class InMemoryDlqStore implements DlqStore {
  private readonly rows = new Map<string, InternalDlqRow>();
  private readonly nowFn: () => number;

  constructor(options: { nowFn?: () => number } = {}) {
    this.nowFn = options.nowFn ?? (() => Date.now());
  }

  async enqueue(
    entry: Omit<DeadLetterEntry, 'id' | 'failedAt' | 'status' | 'replayedAt' | 'lastReplayError' | 'crmRecordId'>,
  ): Promise<DeadLetterEntry> {
    const record: DeadLetterEntry = {
      id: `dlq_${randomUUID().replace(/-/g, '').slice(0, 12)}`,
      failedAt: new Date(this.nowFn()).toISOString(),
      status: 'pending',
      ...entry,
    };
    this.rows.set(record.id, {
      entry: record,
      replayLockToken: null,
      replayLockedUntilMs: null,
    });
    return { ...record };
  }

  async list(filter: DlqListFilter = {}): Promise<DeadLetterEntry[]> {
    const out: DeadLetterEntry[] = [];
    for (const row of this.rows.values()) {
      if (filter.status && row.entry.status !== filter.status) continue;
      if (filter.errorType && row.entry.errorType !== filter.errorType) continue;
      out.push({ ...row.entry });
    }
    return out;
  }

  async countPending(): Promise<number> {
    let count = 0;
    for (const row of this.rows.values()) {
      if (row.entry.status === 'pending' || row.entry.status === 'replaying') {
        count += 1;
      }
    }
    return count;
  }

  async claimPendingForReplay(options: ClaimReplayOptions = {}): Promise<ClaimedReplayBatch> {
    const includePermanent = options.includePermanent ?? false;
    const lockTtlMs = options.lockTtlMs ?? 60_000;
    const limit = options.limit ?? 100;
    const nowMs = this.nowFn();
    const lockToken = randomUUID();
    const claimed: DeadLetterEntry[] = [];
    let skippedPermanent = 0;

    for (const row of this.rows.values()) {
      const claimable =
        row.entry.status === 'pending' ||
        (row.entry.status === 'replaying' &&
          row.replayLockedUntilMs !== null &&
          row.replayLockedUntilMs <= nowMs);

      if (!claimable) continue;

      if (!includePermanent && row.entry.errorType === 'permanent') {
        skippedPermanent += 1;
        continue;
      }

      if (claimed.length >= limit) break;

      row.entry.status = 'replaying';
      row.replayLockToken = lockToken;
      row.replayLockedUntilMs = nowMs + lockTtlMs;
      claimed.push({ ...row.entry });
    }

    return { lockToken, entries: claimed, skippedPermanent };
  }

  async markReplayed(id: string, lockToken: string, crmRecordId: string): Promise<void> {
    const row = this.rows.get(id);
    if (!row || row.replayLockToken !== lockToken) return;
    row.entry.status = 'replayed';
    row.entry.replayedAt = new Date(this.nowFn()).toISOString();
    row.entry.crmRecordId = crmRecordId;
    row.replayLockToken = null;
    row.replayLockedUntilMs = null;
  }

  async releaseReplayClaim(id: string, lockToken: string, errorMessage: string): Promise<void> {
    const row = this.rows.get(id);
    if (!row || row.replayLockToken !== lockToken) return;
    row.entry.status = 'pending';
    row.entry.lastReplayError = errorMessage;
    row.entry.attempts += 1;
    row.replayLockToken = null;
    row.replayLockedUntilMs = null;
  }
}
