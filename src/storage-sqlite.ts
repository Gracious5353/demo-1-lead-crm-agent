import { randomUUID } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import type {
  IdempotencyAcquireResult,
  IdempotencyRecord,
  IdempotencyStore,
  IdempotencyStoreOptions,
} from './idempotency.js';
import type {
  ClaimedReplayBatch,
  ClaimReplayOptions,
  DeadLetterEntry,
  DlqListFilter,
  DlqStore,
} from './retry-dlq.js';
import type {
  CompanyEnrichment,
  InboundLead,
  LeadQualification,
  ProcessedLeadResult,
} from './schemas.js';

interface SqliteIdempotencyRow {
  key: string;
  payload_hash: string;
  status: 'in_progress' | 'completed';
  lock_token: string | null;
  lock_expires_at: number | null;
  created_at: string;
  updated_at: string;
  expires_at: number;
  result_json: string | null;
}

interface SqliteDlqRow {
  id: string;
  idempotency_key: string;
  failed_at: string;
  error_type: 'transient_exhausted' | 'permanent';
  error_message: string;
  attempts: number;
  status: 'pending' | 'replaying' | 'replayed';
  replay_lock_token: string | null;
  replay_locked_until: number | null;
  replayed_at: string | null;
  last_replay_error: string | null;
  crm_record_id: string | null;
  lead_json: string;
  enrichment_json: string;
  qualification_json: string;
}

function runInImmediateTransaction<T>(db: DatabaseSync, fn: () => T): T {
  db.exec('BEGIN IMMEDIATE');
  try {
    const result = fn();
    db.exec('COMMIT');
    return result;
  } catch (err) {
    try {
      db.exec('ROLLBACK');
    } catch {
      // Ignore rollback errors if transaction already aborted
    }
    throw err;
  }
}

function mapDlqRow(row: SqliteDlqRow): DeadLetterEntry {
  return {
    id: row.id,
    idempotencyKey: row.idempotency_key,
    failedAt: row.failed_at,
    errorType: row.error_type,
    errorMessage: row.error_message,
    attempts: row.attempts,
    status: row.status,
    ...(row.replayed_at ? { replayedAt: row.replayed_at } : {}),
    ...(row.last_replay_error ? { lastReplayError: row.last_replay_error } : {}),
    ...(row.crm_record_id ? { crmRecordId: row.crm_record_id } : {}),
    lead: JSON.parse(row.lead_json) as InboundLead,
    enrichment: JSON.parse(row.enrichment_json) as CompanyEnrichment,
    qualification: JSON.parse(row.qualification_json) as LeadQualification,
  };
}

/**
 * ACID SQLite WAL idempotency store using `BEGIN IMMEDIATE` single-flight lock acquisition,
 * TTL expiration, stale-lock lease recovery, and parameterized bindings (immune to prototype keys).
 */
export class SqliteIdempotencyStore implements IdempotencyStore {
  private readonly ttlMs: number;
  private readonly lockTtlMs: number;
  private readonly nowFn: () => number;

  constructor(
    private readonly db: DatabaseSync,
    options: IdempotencyStoreOptions = {},
  ) {
    this.ttlMs = options.ttlMs ?? 86_400_000;
    this.lockTtlMs = options.lockTtlMs ?? 60_000;
    this.nowFn = options.nowFn ?? (() => Date.now());
  }

  async acquireOrGet(key: string, payloadHash: string): Promise<IdempotencyAcquireResult> {
    return runInImmediateTransaction(this.db, () => {
      const nowMs = this.nowFn();
      const nowIso = new Date(nowMs).toISOString();
      const selectStmt = this.db.prepare(
        `SELECT key, payload_hash, status, lock_token, lock_expires_at, created_at, updated_at, expires_at, result_json
         FROM idempotency_keys
         WHERE key = ?`,
      );
      const row = selectStmt.get(key) as unknown as SqliteIdempotencyRow | undefined;

      if (row) {
        if (row.status === 'completed') {
          if (row.expires_at > nowMs && row.result_json) {
            if (row.payload_hash !== payloadHash) {
              return { kind: 'conflict', existingPayloadHash: row.payload_hash };
            }
            return {
              kind: 'cached',
              record: {
                key: row.key,
                payloadHash: row.payload_hash,
                createdAt: row.created_at,
                expiresAt: new Date(row.expires_at).toISOString(),
                result: JSON.parse(row.result_json) as ProcessedLeadResult,
              },
            };
          }
          // Completed record TTL expired — overwrite atomically below.
        } else if (row.status === 'in_progress') {
          if (row.lock_expires_at !== null && row.lock_expires_at > nowMs) {
            if (row.payload_hash !== payloadHash) {
              return { kind: 'conflict', existingPayloadHash: row.payload_hash };
            }
            return {
              kind: 'in_progress',
              lockedUntil: new Date(row.lock_expires_at).toISOString(),
            };
          }
          // Stale lock lease expired — take over atomically below.
        }

        const lockToken = randomUUID();
        this.db
          .prepare(
            `UPDATE idempotency_keys
             SET payload_hash = ?, status = 'in_progress', lock_token = ?, lock_expires_at = ?,
                 created_at = ?, updated_at = ?, expires_at = ?, result_json = NULL
             WHERE key = ?`,
          )
          .run(
            payloadHash,
            lockToken,
            nowMs + this.lockTtlMs,
            nowIso,
            nowIso,
            nowMs + this.ttlMs,
            key,
          );
        return { kind: 'acquired', lockToken };
      }

      const lockToken = randomUUID();
      this.db
        .prepare(
          `INSERT INTO idempotency_keys (
             key, payload_hash, status, lock_token, lock_expires_at,
             created_at, updated_at, expires_at, result_json
           ) VALUES (?, ?, 'in_progress', ?, ?, ?, ?, ?, NULL)`,
        )
        .run(
          key,
          payloadHash,
          lockToken,
          nowMs + this.lockTtlMs,
          nowIso,
          nowIso,
          nowMs + this.ttlMs,
        );
      return { kind: 'acquired', lockToken };
    });
  }

  async complete(key: string, lockToken: string, record: IdempotencyRecord): Promise<void> {
    runInImmediateTransaction(this.db, () => {
      const nowMs = this.nowFn();
      const nowIso = new Date(nowMs).toISOString();
      const expiresAtMs = nowMs + this.ttlMs;
      this.db
        .prepare(
          `UPDATE idempotency_keys
           SET status = 'completed',
               lock_token = NULL,
               lock_expires_at = NULL,
               updated_at = ?,
               expires_at = ?,
               result_json = ?
           WHERE key = ? AND status = 'in_progress' AND lock_token = ?`,
        )
        .run(nowIso, expiresAtMs, JSON.stringify(record.result), key, lockToken);
    });
  }

  async releaseLock(key: string, lockToken: string): Promise<void> {
    runInImmediateTransaction(this.db, () => {
      this.db
        .prepare(
          `DELETE FROM idempotency_keys
           WHERE key = ? AND status = 'in_progress' AND lock_token = ?`,
        )
        .run(key, lockToken);
    });
  }

  async updateResult(key: string, result: ProcessedLeadResult): Promise<void> {
    runInImmediateTransaction(this.db, () => {
      const nowIso = new Date(this.nowFn()).toISOString();
      this.db
        .prepare(
          `UPDATE idempotency_keys
           SET result_json = ?, updated_at = ?
           WHERE key = ? AND status = 'completed'`,
        )
        .run(JSON.stringify(result), nowIso, key);
    });
  }

  async get(key: string): Promise<IdempotencyRecord | null> {
    const nowMs = this.nowFn();
    const row = this.db
      .prepare(
        `SELECT key, payload_hash, status, lock_token, lock_expires_at, created_at, updated_at, expires_at, result_json
         FROM idempotency_keys
         WHERE key = ?`,
      )
      .get(key) as unknown as SqliteIdempotencyRow | undefined;

    if (!row || row.status !== 'completed' || !row.result_json) {
      return null;
    }
    if (row.expires_at <= nowMs) {
      return null;
    }
    return {
      key: row.key,
      payloadHash: row.payload_hash,
      createdAt: row.created_at,
      expiresAt: new Date(row.expires_at).toISOString(),
      result: JSON.parse(row.result_json) as ProcessedLeadResult,
    };
  }
}

/**
 * ACID SQLite WAL Dead-Letter Queue with concurrency-safe replay leasing,
 * per-entry completion durability, and permanent-error skip guards.
 */
export class SqliteDlqStore implements DlqStore {
  private readonly nowFn: () => number;

  constructor(
    private readonly db: DatabaseSync,
    options: { nowFn?: () => number } = {},
  ) {
    this.nowFn = options.nowFn ?? (() => Date.now());
  }

  async enqueue(
    entry: Omit<
      DeadLetterEntry,
      'id' | 'failedAt' | 'status' | 'replayedAt' | 'lastReplayError' | 'crmRecordId'
    >,
  ): Promise<DeadLetterEntry> {
    return runInImmediateTransaction(this.db, () => {
      const id = `dlq_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
      const failedAt = new Date(this.nowFn()).toISOString();

      this.db
        .prepare(
          `INSERT INTO dead_letter_queue (
             id, idempotency_key, failed_at, error_type, error_message, attempts,
             status, replay_lock_token, replay_locked_until, replayed_at, last_replay_error,
             crm_record_id, lead_json, enrichment_json, qualification_json
           ) VALUES (?, ?, ?, ?, ?, ?, 'pending', NULL, NULL, NULL, NULL, NULL, ?, ?, ?)`,
        )
        .run(
          id,
          entry.idempotencyKey,
          failedAt,
          entry.errorType,
          entry.errorMessage,
          entry.attempts,
          JSON.stringify(entry.lead),
          JSON.stringify(entry.enrichment),
          JSON.stringify(entry.qualification),
        );

      return {
        id,
        failedAt,
        status: 'pending',
        ...entry,
      };
    });
  }

  async list(filter: DlqListFilter = {}): Promise<DeadLetterEntry[]> {
    const clauses: string[] = [];
    const params: string[] = [];

    if (filter.status) {
      clauses.push('status = ?');
      params.push(filter.status);
    }
    if (filter.errorType) {
      clauses.push('error_type = ?');
      params.push(filter.errorType);
    }

    const whereSql = clauses.length > 0 ? `WHERE ${clauses.join(' AND ')}` : '';
    const rows = this.db
      .prepare(
        `SELECT id, idempotency_key, failed_at, error_type, error_message, attempts,
                status, replay_lock_token, replay_locked_until, replayed_at, last_replay_error,
                crm_record_id, lead_json, enrichment_json, qualification_json
         FROM dead_letter_queue
         ${whereSql}
         ORDER BY failed_at ASC, rowid ASC`,
      )
      .all(...params) as unknown as SqliteDlqRow[];

    return rows.map(mapDlqRow);
  }

  async countPending(): Promise<number> {
    const row = this.db
      .prepare(
        `SELECT COUNT(*) AS count
         FROM dead_letter_queue
         WHERE status IN ('pending', 'replaying')`,
      )
      .get() as unknown as { count: number } | undefined;
    return Number(row?.count ?? 0);
  }

  async claimPendingForReplay(options: ClaimReplayOptions = {}): Promise<ClaimedReplayBatch> {
    const includePermanent = options.includePermanent ?? false;
    const lockTtlMs = options.lockTtlMs ?? 60_000;
    const limit = options.limit ?? 100;

    return runInImmediateTransaction(this.db, () => {
      const nowMs = this.nowFn();
      const lockToken = randomUUID();
      const lockUntil = nowMs + lockTtlMs;

      const skippedRow = includePermanent
        ? { count: 0 }
        : ((this.db
            .prepare(
              `SELECT COUNT(*) AS count
               FROM dead_letter_queue
               WHERE error_type = 'permanent'
                 AND (status = 'pending' OR (status = 'replaying' AND replay_locked_until <= ?))`,
            )
            .get(nowMs) as unknown as { count: number } | undefined) ?? { count: 0 });

      const filterErrorSql = includePermanent ? '' : `AND error_type != 'permanent'`;
      const rows = this.db
        .prepare(
          `SELECT id, idempotency_key, failed_at, error_type, error_message, attempts,
                  status, replay_lock_token, replay_locked_until, replayed_at, last_replay_error,
                  crm_record_id, lead_json, enrichment_json, qualification_json
           FROM dead_letter_queue
           WHERE (status = 'pending' OR (status = 'replaying' AND replay_locked_until <= ?))
             ${filterErrorSql}
           ORDER BY failed_at ASC, rowid ASC
           LIMIT ?`,
        )
        .all(nowMs, limit) as unknown as SqliteDlqRow[];

      const updateStmt = this.db.prepare(
        `UPDATE dead_letter_queue
         SET status = 'replaying', replay_lock_token = ?, replay_locked_until = ?
         WHERE id = ?`,
      );
      for (const row of rows) {
        updateStmt.run(lockToken, lockUntil, row.id);
      }

      return {
        lockToken,
        entries: rows.map((row) => mapDlqRow({ ...row, status: 'replaying' })),
        skippedPermanent: Number(skippedRow.count ?? 0),
      };
    });
  }

  async markReplayed(id: string, lockToken: string, crmRecordId: string): Promise<void> {
    runInImmediateTransaction(this.db, () => {
      const replayedAt = new Date(this.nowFn()).toISOString();
      this.db
        .prepare(
          `UPDATE dead_letter_queue
           SET status = 'replayed',
               replayed_at = ?,
               crm_record_id = ?,
               replay_lock_token = NULL,
               replay_locked_until = NULL
           WHERE id = ? AND replay_lock_token = ?`,
        )
        .run(replayedAt, crmRecordId, id, lockToken);
    });
  }

  async releaseReplayClaim(id: string, lockToken: string, errorMessage: string): Promise<void> {
    runInImmediateTransaction(this.db, () => {
      this.db
        .prepare(
          `UPDATE dead_letter_queue
           SET status = 'pending',
               last_replay_error = ?,
               attempts = attempts + 1,
               replay_lock_token = NULL,
               replay_locked_until = NULL
           WHERE id = ? AND replay_lock_token = ?`,
        )
        .run(errorMessage, id, lockToken);
    });
  }
}

export interface SqliteStorageOptions extends IdempotencyStoreOptions {
  dbPath: string;
}

/**
 * Unified SQLite WAL storage engine owning the DatabaseSync connection, schema migrations,
 * health verification, and clean shutdown.
 */
export class SqliteStorage {
  readonly db: DatabaseSync;
  readonly idempotencyStore: SqliteIdempotencyStore;
  readonly dlqStore: SqliteDlqStore;
  private closed = false;

  constructor(options: SqliteStorageOptions) {
    if (options.dbPath !== ':memory:') {
      mkdirSync(path.dirname(path.resolve(options.dbPath)), { recursive: true });
    }
    this.db = new DatabaseSync(options.dbPath);
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;
      PRAGMA busy_timeout = 5000;
      PRAGMA foreign_keys = ON;
    `);
    this.initSchema();
    this.idempotencyStore = new SqliteIdempotencyStore(this.db, options);
    this.dlqStore = new SqliteDlqStore(this.db, options);
  }

  private initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS idempotency_keys (
        key TEXT PRIMARY KEY,
        payload_hash TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('in_progress', 'completed')),
        lock_token TEXT,
        lock_expires_at INTEGER,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        expires_at INTEGER NOT NULL,
        result_json TEXT
      ) STRICT;

      CREATE INDEX IF NOT EXISTS idx_idempotency_expires_at
        ON idempotency_keys (expires_at);

      CREATE TABLE IF NOT EXISTS dead_letter_queue (
        id TEXT PRIMARY KEY,
        idempotency_key TEXT NOT NULL,
        failed_at TEXT NOT NULL,
        error_type TEXT NOT NULL CHECK (error_type IN ('transient_exhausted', 'permanent')),
        error_message TEXT NOT NULL,
        attempts INTEGER NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('pending', 'replaying', 'replayed')),
        replay_lock_token TEXT,
        replay_locked_until INTEGER,
        replayed_at TEXT,
        last_replay_error TEXT,
        crm_record_id TEXT,
        lead_json TEXT NOT NULL,
        enrichment_json TEXT NOT NULL,
        qualification_json TEXT NOT NULL
      ) STRICT;

      CREATE INDEX IF NOT EXISTS idx_dlq_status_error_type
        ON dead_letter_queue (status, error_type);

      CREATE TABLE IF NOT EXISTS health_probes (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        checked_at TEXT NOT NULL
      ) STRICT;
    `);
  }

  /**
   * Verifies SQLite is open and genuinely writable via a lightweight upsert probe.
   */
  checkHealth(): { writable: boolean; error?: string } {
    if (this.closed) {
      return { writable: false, error: 'Database is closed' };
    }
    try {
      const nowIso = new Date().toISOString();
      this.db
        .prepare(
          `INSERT INTO health_probes (id, checked_at) VALUES (1, ?)
           ON CONFLICT(id) DO UPDATE SET checked_at = excluded.checked_at`,
        )
        .run(nowIso);
      return { writable: true };
    } catch (err) {
      return {
        writable: false,
        error: err instanceof Error ? err.message : String(err),
      };
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.db.close();
  }
}
