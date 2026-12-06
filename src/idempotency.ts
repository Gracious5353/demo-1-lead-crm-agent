import { createHash } from 'node:crypto';
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import path from 'node:path';
import type { InboundLead, ProcessedLeadResult } from './schemas.js';

export interface IdempotencyRecord {
  key: string;
  payloadHash: string;
  createdAt: string;
  result: ProcessedLeadResult;
}

export class IdempotencyConflictError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'IdempotencyConflictError';
  }
}

export class IdempotencyInProgressError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'IdempotencyInProgressError';
  }
}

/**
 * Computes a deterministic idempotency key from an explicit header/body key
 * or falls back to a canonical SHA-256 fingerprint of email, company, source, and message.
 */
export function resolveIdempotencyKey(lead: InboundLead, headerKey?: string): string {
  const explicit = headerKey?.trim() || lead.idempotencyKey?.trim();
  if (explicit && explicit.length >= 8) {
    return explicit;
  }
  const canonical = JSON.stringify({
    email: lead.email.toLowerCase(),
    company: lead.company.toLowerCase(),
    source: lead.source,
    message: lead.message.trim(),
  });
  return `auto_${createHash('sha256').update(canonical).digest('hex').slice(0, 24)}`;
}

export function hashLeadPayload(lead: InboundLead): string {
  return createHash('sha256')
    .update(
      JSON.stringify({
        email: lead.email,
        company: lead.company,
        message: lead.message,
        source: lead.source,
      }),
    )
    .digest('hex');
}

export interface IdempotencyStore {
  get(key: string): Promise<IdempotencyRecord | null>;
  acquireLock(key: string): Promise<boolean>;
  releaseLock(key: string): Promise<void>;
  save(record: IdempotencyRecord): Promise<void>;
}

/**
 * File-backed JSON idempotency store with atomic temp-file rename and in-process lock guards.
 */
export class FileIdempotencyStore implements IdempotencyStore {
  private readonly locks = new Set<string>();

  constructor(private readonly filePath: string) {}

  private async readAll(): Promise<Record<string, IdempotencyRecord>> {
    try {
      const raw = await readFile(this.filePath, 'utf8');
      return JSON.parse(raw) as Record<string, IdempotencyRecord>;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') {
        return {};
      }
      throw err;
    }
  }

  async get(key: string): Promise<IdempotencyRecord | null> {
    const records = await this.readAll();
    return records[key] ?? null;
  }

  async acquireLock(key: string): Promise<boolean> {
    if (this.locks.has(key)) {
      return false;
    }
    this.locks.add(key);
    return true;
  }

  async releaseLock(key: string): Promise<void> {
    this.locks.delete(key);
  }

  async save(record: IdempotencyRecord): Promise<void> {
    const dir = path.dirname(this.filePath);
    await mkdir(dir, { recursive: true });
    const records = await this.readAll();
    records[record.key] = record;
    const tmpPath = `${this.filePath}.${process.pid}.${Date.now()}.tmp`;
    await writeFile(tmpPath, JSON.stringify(records, null, 2), 'utf8');
    await rename(tmpPath, this.filePath);
  }
}

export class InMemoryIdempotencyStore implements IdempotencyStore {
  private readonly records = new Map<string, IdempotencyRecord>();
  private readonly locks = new Set<string>();

  async get(key: string): Promise<IdempotencyRecord | null> {
    return this.records.get(key) ?? null;
  }

  async acquireLock(key: string): Promise<boolean> {
    if (this.locks.has(key)) {
      return false;
    }
    this.locks.add(key);
    return true;
  }

  async releaseLock(key: string): Promise<void> {
    this.locks.delete(key);
  }

  async save(record: IdempotencyRecord): Promise<void> {
    this.records.set(record.key, record);
  }
}
