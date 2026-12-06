import { createHash, randomUUID } from 'node:crypto';
import type { InboundLead, ProcessedLeadResult } from './schemas.js';

export interface IdempotencyRecord {
  key: string;
  payloadHash: string;
  createdAt: string;
  expiresAt: string;
  result: ProcessedLeadResult;
}

export type IdempotencyAcquireResult =
  | { kind: 'acquired'; lockToken: string }
  | { kind: 'cached'; record: IdempotencyRecord }
  | { kind: 'conflict'; existingPayloadHash: string }
  | { kind: 'in_progress'; lockedUntil: string };

export class InvalidIdempotencyKeyError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'InvalidIdempotencyKeyError';
  }
}

export class IdempotencyConflictError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'IdempotencyConflictError';
  }
}

export class IdempotencyInProgressError extends Error {
  constructor(
    message: string,
    public readonly lockedUntil?: string,
  ) {
    super(message);
    this.name = 'IdempotencyInProgressError';
  }
}

const VALID_IDEMPOTENCY_KEY_RE = /^[A-Za-z0-9._:@/-]{8,128}$/;

/**
 * Validates an explicit idempotency key (from header or body). Never silently ignores bad keys.
 */
export function validateExplicitIdempotencyKey(rawKey: string): string {
  const trimmed = rawKey.trim();
  if (!VALID_IDEMPOTENCY_KEY_RE.test(trimmed)) {
    throw new InvalidIdempotencyKeyError(
      'X-Idempotency-Key must be 8-128 characters matching [A-Za-z0-9._:@/-]',
    );
  }
  return trimmed;
}

/**
 * Computes a canonical SHA-256 hash over ALL meaningful lead fields so reusing an
 * idempotency key with any modified lead attribute reliably triggers 409 Conflict.
 */
export function hashLeadPayload(lead: InboundLead): string {
  return createHash('sha256')
    .update(
      JSON.stringify({
        email: lead.email.toLowerCase(),
        fullName: lead.fullName.trim(),
        company: lead.company.trim(),
        website: lead.website?.trim() ?? null,
        role: lead.role?.trim() ?? null,
        employeesCount: lead.employeesCount ?? null,
        monthlyLeadVolume: lead.monthlyLeadVolume ?? null,
        budgetUsd: lead.budgetUsd ?? null,
        message: lead.message.trim(),
        source: lead.source,
      }),
    )
    .digest('hex');
}

/**
 * Resolves the idempotency key from an explicit X-Idempotency-Key header, body field,
 * or falls back to a canonical SHA-256 fingerprint of all meaningful lead fields.
 */
export function resolveIdempotencyKey(lead: InboundLead, headerKey?: string): string {
  if (headerKey !== undefined) {
    return validateExplicitIdempotencyKey(headerKey);
  }
  if (lead.idempotencyKey !== undefined) {
    return validateExplicitIdempotencyKey(lead.idempotencyKey);
  }
  return `auto_${hashLeadPayload(lead).slice(0, 24)}`;
}

export interface IdempotencyStoreOptions {
  ttlMs?: number;
  lockTtlMs?: number;
  nowFn?: () => number;
}

/**
 * Atomic single-flight idempotency store interface (implemented by SQLite WAL and In-Memory;
 * designed for drop-in Postgres/Redis replacement).
 */
export interface IdempotencyStore {
  acquireOrGet(key: string, payloadHash: string): Promise<IdempotencyAcquireResult>;
  complete(key: string, lockToken: string, record: IdempotencyRecord): Promise<void>;
  releaseLock(key: string, lockToken: string): Promise<void>;
  updateResult(key: string, result: ProcessedLeadResult): Promise<void>;
  get(key: string): Promise<IdempotencyRecord | null>;
}

interface InMemoryEntry {
  status: 'in_progress' | 'completed';
  payloadHash: string;
  lockToken: string | null;
  lockExpiresAtMs: number | null;
  expiresAtMs: number;
  record: IdempotencyRecord | null;
}

/**
 * Prototype-safe (`Object.create(null)`) atomic in-memory idempotency store with TTL and
 * stale-lock lease recovery. Intended for unit tests and ephemeral benchmarks.
 */
export class InMemoryIdempotencyStore implements IdempotencyStore {
  private readonly entries: Record<string, InMemoryEntry | undefined> = Object.create(null);
  private readonly ttlMs: number;
  private readonly lockTtlMs: number;
  private readonly nowFn: () => number;

  constructor(options: IdempotencyStoreOptions = {}) {
    this.ttlMs = options.ttlMs ?? 86_400_000;
    this.lockTtlMs = options.lockTtlMs ?? 60_000;
    this.nowFn = options.nowFn ?? (() => Date.now());
  }

  async acquireOrGet(key: string, payloadHash: string): Promise<IdempotencyAcquireResult> {
    const nowMs = this.nowFn();
    const existing = this.entries[key];

    if (existing) {
      if (existing.status === 'completed') {
        if (existing.expiresAtMs > nowMs && existing.record) {
          if (existing.payloadHash !== payloadHash) {
            return { kind: 'conflict', existingPayloadHash: existing.payloadHash };
          }
          return { kind: 'cached', record: existing.record };
        }
        // Expired completed record — fall through and reclaim atomically.
      } else if (existing.status === 'in_progress') {
        if (existing.lockExpiresAtMs !== null && existing.lockExpiresAtMs > nowMs) {
          if (existing.payloadHash !== payloadHash) {
            return { kind: 'conflict', existingPayloadHash: existing.payloadHash };
          }
          return {
            kind: 'in_progress',
            lockedUntil: new Date(existing.lockExpiresAtMs).toISOString(),
          };
        }
        // Stale crashed lock — fall through and take over lease atomically.
      }
    }

    const lockToken = randomUUID();
    this.entries[key] = {
      status: 'in_progress',
      payloadHash,
      lockToken,
      lockExpiresAtMs: nowMs + this.lockTtlMs,
      expiresAtMs: nowMs + this.ttlMs,
      record: null,
    };
    return { kind: 'acquired', lockToken };
  }

  async complete(key: string, lockToken: string, record: IdempotencyRecord): Promise<void> {
    const existing = this.entries[key];
    if (!existing || existing.status !== 'in_progress' || existing.lockToken !== lockToken) {
      return;
    }
    const nowMs = this.nowFn();
    const expiresAtMs = nowMs + this.ttlMs;
    const storedRecord: IdempotencyRecord = {
      ...record,
      expiresAt: new Date(expiresAtMs).toISOString(),
    };
    this.entries[key] = {
      status: 'completed',
      payloadHash: record.payloadHash,
      lockToken: null,
      lockExpiresAtMs: null,
      expiresAtMs,
      record: storedRecord,
    };
  }

  async releaseLock(key: string, lockToken: string): Promise<void> {
    const existing = this.entries[key];
    if (existing && existing.status === 'in_progress' && existing.lockToken === lockToken) {
      delete this.entries[key];
    }
  }

  async updateResult(key: string, result: ProcessedLeadResult): Promise<void> {
    const existing = this.entries[key];
    if (!existing || existing.status !== 'completed' || !existing.record) {
      return;
    }
    existing.record = {
      ...existing.record,
      result,
    };
  }

  async get(key: string): Promise<IdempotencyRecord | null> {
    const nowMs = this.nowFn();
    const existing = this.entries[key];
    if (!existing || existing.status !== 'completed' || !existing.record) {
      return null;
    }
    if (existing.expiresAtMs <= nowMs) {
      delete this.entries[key];
      return null;
    }
    return existing.record;
  }
}
