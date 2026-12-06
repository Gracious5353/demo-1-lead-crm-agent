import { randomUUID } from 'node:crypto';
import { appendFile, mkdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import type { CompanyEnrichment, InboundLead, LeadQualification } from './schemas.js';

export class TransientDeliveryError extends Error {
  constructor(
    message: string,
    public readonly statusCode?: number,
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

export interface RetryOptions {
  maxAttempts: number;
  baseDelayMs: number;
  sleepFn?: (ms: number) => Promise<void>;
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

const defaultSleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Retries transient errors with exponential backoff and stops immediately on permanent errors.
 */
export async function withRetry<T>(fn: (attempt: number) => Promise<T>, options: RetryOptions): Promise<RetryResult<T>> {
  const sleep = options.sleepFn ?? defaultSleep;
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
      const backoffMs = options.baseDelayMs * 2 ** (attempt - 1);
      await sleep(backoffMs);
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
  status: 'pending' | 'replayed';
  replayedAt?: string;
  lead: InboundLead;
  enrichment: CompanyEnrichment;
  qualification: LeadQualification;
}

/**
 * Append-only JSONL dead-letter queue with replay status tracking.
 */
export class DeadLetterQueue {
  constructor(private readonly filePath: string) {}

  async enqueue(entry: Omit<DeadLetterEntry, 'id' | 'failedAt' | 'status'>): Promise<DeadLetterEntry> {
    await mkdir(path.dirname(this.filePath), { recursive: true });
    const record: DeadLetterEntry = {
      id: `dlq_${randomUUID().slice(0, 12)}`,
      failedAt: new Date().toISOString(),
      status: 'pending',
      ...entry,
    };
    await appendFile(this.filePath, `${JSON.stringify(record)}\n`, 'utf8');
    return record;
  }

  async list(): Promise<DeadLetterEntry[]> {
    try {
      const raw = await readFile(this.filePath, 'utf8');
      return raw
        .split('\n')
        .map((line) => line.trim())
        .filter(Boolean)
        .map((line) => JSON.parse(line) as DeadLetterEntry);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') {
        return [];
      }
      throw err;
    }
  }

  async markReplayed(ids: Set<string>): Promise<void> {
    if (ids.size === 0) return;
    const entries = await this.list();
    const now = new Date().toISOString();
    const updated = entries.map((entry) =>
      ids.has(entry.id)
        ? { ...entry, status: 'replayed' as const, replayedAt: now }
        : entry,
    );
    await mkdir(path.dirname(this.filePath), { recursive: true });
    const content = updated.map((e) => JSON.stringify(e)).join('\n') + (updated.length ? '\n' : '');
    await writeFile(this.filePath, content, 'utf8');
  }
}
