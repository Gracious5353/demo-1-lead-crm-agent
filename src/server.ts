import { createHash, createHmac, randomUUID, timingSafeEqual } from 'node:crypto';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { pathToFileURL } from 'node:url';
import { ZodError } from 'zod';
import {
  HubSpotCrmDestination,
  InMemoryCrmDestination,
  InMemorySlackNotifier,
  WebhookSlackNotifier,
} from './crm.js';
import { HybridLeadEnricher } from './enrichment.js';
import { loadEnvFileIfPresent, loadRuntimeConfig, type NotificationMode } from './env.js';
import {
  IdempotencyConflictError,
  IdempotencyInProgressError,
  InvalidIdempotencyKeyError,
} from './idempotency.js';
import {
  NdjsonLogger,
  noopLogger,
  type StructuredLogger,
  WorkerMetrics,
} from './observability.js';
import { LeadQualificationPipeline } from './pipeline.js';
import type { DlqStore } from './retry-dlq.js';
import { DeterministicRuleScorer, GeminiLeadScorer } from './scorer.js';
import { SqliteStorage } from './storage-sqlite.js';

export const DEFAULT_MAX_BODY_BYTES = 64 * 1024; // 64 KiB
export const DEFAULT_HMAC_TOLERANCE_SECONDS = 300; // 5 minutes

export class PayloadTooLargeError extends Error {
  constructor(maxBytes: number) {
    super(`Request body exceeds maximum allowed size of ${maxBytes} bytes`);
    this.name = 'PayloadTooLargeError';
  }
}

/**
 * Constant-time string comparison using fixed-length SHA-256 digests so timing attacks
 * cannot infer secret content or secret length.
 */
export function timingSafeStringEqual(provided: string, expected: string): boolean {
  const a = createHash('sha256').update(provided).digest();
  const b = createHash('sha256').update(expected).digest();
  return timingSafeEqual(a, b);
}

/**
 * Computes `sha256=<hex>` HMAC-SHA256 signature over `${timestampSeconds}.${rawBody}`.
 */
export function signWebhookPayload(
  secret: string,
  timestampSeconds: number | string,
  rawBody: string,
): string {
  const digest = createHmac('sha256', secret)
    .update(`${timestampSeconds}.${rawBody}`)
    .digest('hex');
  return `sha256=${digest}`;
}

export function verifyWebhookHmacSignature(params: {
  secret: string;
  signatureHeader: string | undefined;
  timestampHeader: string | undefined;
  rawBody: string;
  toleranceSeconds?: number;
  nowMs?: number;
}): { ok: boolean; reason?: string } {
  const {
    secret,
    signatureHeader,
    timestampHeader,
    rawBody,
    toleranceSeconds = DEFAULT_HMAC_TOLERANCE_SECONDS,
    nowMs = Date.now(),
  } = params;

  if (!signatureHeader || !timestampHeader) {
    return { ok: false, reason: 'Missing X-Signature-256 or X-Webhook-Timestamp header' };
  }

  const parsedTs = Number(timestampHeader.trim());
  if (!Number.isInteger(parsedTs) || parsedTs <= 0) {
    return { ok: false, reason: 'Invalid X-Webhook-Timestamp header' };
  }

  const nowSeconds = Math.floor(nowMs / 1000);
  if (Math.abs(nowSeconds - parsedTs) > toleranceSeconds) {
    return {
      ok: false,
      reason: `Webhook timestamp outside allowed ${toleranceSeconds}s replay window`,
    };
  }

  const expectedHex = createHmac('sha256', secret)
    .update(`${parsedTs}.${rawBody}`)
    .digest('hex');
  const providedNormalized = signatureHeader.trim().replace(/^sha256=/i, '').toLowerCase();

  if (!/^[0-9a-f]{64}$/.test(providedNormalized)) {
    return { ok: false, reason: 'Malformed X-Signature-256 digest' };
  }

  const expectedBuf = Buffer.from(expectedHex, 'hex');
  const providedBuf = Buffer.from(providedNormalized, 'hex');
  if (expectedBuf.length !== providedBuf.length || !timingSafeEqual(expectedBuf, providedBuf)) {
    return { ok: false, reason: 'Invalid webhook HMAC signature' };
  }

  return { ok: true };
}

function sendJson(
  res: ServerResponse,
  statusCode: number,
  body: unknown,
  extraHeaders: Record<string, string> = {},
): void {
  res.writeHead(statusCode, {
    'content-type': 'application/json; charset=utf-8',
    ...extraHeaders,
  });
  res.end(JSON.stringify(body, null, 2));
}

function sendText(
  res: ServerResponse,
  statusCode: number,
  contentType: string,
  body: string,
  extraHeaders: Record<string, string> = {},
): void {
  res.writeHead(statusCode, {
    'content-type': contentType,
    ...extraHeaders,
  });
  res.end(body);
}

async function readRawBody(req: IncomingMessage, maxBytes: number): Promise<string> {
  const declaredLen = req.headers['content-length'];
  if (typeof declaredLen === 'string') {
    const parsedLen = Number.parseInt(declaredLen, 10);
    if (Number.isFinite(parsedLen) && parsedLen > maxBytes) {
      throw new PayloadTooLargeError(maxBytes);
    }
  }

  const chunks: Buffer[] = [];
  let totalBytes = 0;

  for await (const chunk of req) {
    const buf = typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk;
    totalBytes += buf.byteLength;
    if (totalBytes > maxBytes) {
      throw new PayloadTooLargeError(maxBytes);
    }
    chunks.push(buf);
  }

  return Buffer.concat(chunks).toString('utf8');
}

function getSingleHeader(req: IncomingMessage, name: string): string | undefined {
  const val = req.headers[name.toLowerCase()];
  if (typeof val === 'string') return val;
  if (Array.isArray(val) && val.length > 0) return val[0];
  return undefined;
}

function extractAdminToken(req: IncomingMessage): string | undefined {
  const auth = getSingleHeader(req, 'authorization');
  if (auth && /^bearer\s+/i.test(auth)) {
    return auth.replace(/^bearer\s+/i, '').trim();
  }
  return getSingleHeader(req, 'x-admin-api-key')?.trim();
}

function parseNotificationModeHeader(raw: string | undefined): NotificationMode | undefined {
  if (!raw) return undefined;
  const normalized = raw.trim().toLowerCase();
  if (normalized === 'n8n' || normalized === 'worker' || normalized === 'disabled') {
    return normalized;
  }
  return undefined;
}

export interface AdapterHealthSummary {
  storage: string;
  scorer: string;
  crm: string;
  slack: string;
  enricher: string;
  notificationMode: NotificationMode;
  webhookAuth: 'hmac_and_shared_secret' | 'hmac' | 'shared_secret' | 'unauthenticated_dev';
  adminAuth: 'api_key' | 'blocked_missing_admin_key' | 'unauthenticated_dev';
}

export interface ServerConfig {
  pipeline: LeadQualificationPipeline;
  dlq: DlqStore;
  sharedSecret?: string;
  hmacSecret?: string;
  adminApiKey?: string;
  hmacToleranceSeconds?: number;
  maxBodyBytes?: number;
  logger?: StructuredLogger;
  metrics?: WorkerMetrics;
  checkStorageHealth?: () => { writable: boolean; error?: string };
  adapters?: AdapterHealthSummary;
  nowFn?: () => number;
}

/**
 * Creates the hardened HTTP server consumed by n8n Webhook / HTTP Request nodes and ops tooling.
 */
export function createLeadServer(config: ServerConfig): Server {
  const maxBodyBytes = config.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
  const hmacToleranceSeconds = config.hmacToleranceSeconds ?? DEFAULT_HMAC_TOLERANCE_SECONDS;
  const logger = config.logger ?? noopLogger;
  const metrics = config.metrics ?? new WorkerMetrics();
  const nowFn = config.nowFn ?? (() => Date.now());
  const startedAtMs = Date.now();

  const hasWebhookAuth = Boolean(config.hmacSecret || config.sharedSecret);
  const hasAdminAuth = Boolean(config.adminApiKey);

  if (!hasWebhookAuth && !hasAdminAuth) {
    logger.warn('server_unauthenticated_dev_mode', {
      message:
        'Running in unauthenticated local dev mode. Set WEBHOOK_HMAC_SECRET (or WEBHOOK_SHARED_SECRET) and ADMIN_API_KEY before exposing publicly.',
    });
  } else if (hasWebhookAuth && !hasAdminAuth) {
    logger.warn('admin_endpoints_locked_missing_key', {
      message:
        'Webhook authentication is enabled without ADMIN_API_KEY. Admin endpoints (/dlq, /dlq/replay, /metrics) will return 403 until ADMIN_API_KEY is set.',
    });
  }

  const verifyAdminAccess = (req: IncomingMessage): { allowed: boolean; status: number; message: string } => {
    if (config.adminApiKey) {
      const provided = extractAdminToken(req);
      if (!provided || !timingSafeStringEqual(provided, config.adminApiKey)) {
        return {
          allowed: false,
          status: 401,
          message: 'Unauthorized: valid ADMIN_API_KEY required (Authorization: Bearer or X-Admin-Api-Key)',
        };
      }
      return { allowed: true, status: 200, message: '' };
    }
    if (hasWebhookAuth) {
      return {
        allowed: false,
        status: 403,
        message: 'Forbidden: ADMIN_API_KEY must be configured separately from webhook secrets to access admin endpoints',
      };
    }
    return { allowed: true, status: 200, message: '' };
  };

  const verifyWebhookAccess = (
    req: IncomingMessage,
    rawBody: string,
  ): { allowed: boolean; reason?: string } => {
    if (!hasWebhookAuth) {
      return { allowed: true };
    }

    const sigHeader = getSingleHeader(req, 'x-signature-256');
    const tsHeader = getSingleHeader(req, 'x-webhook-timestamp');
    const sharedHeader = getSingleHeader(req, 'x-webhook-secret');

    if (config.hmacSecret && (sigHeader !== undefined || !config.sharedSecret)) {
      const hmacCheck = verifyWebhookHmacSignature({
        secret: config.hmacSecret,
        signatureHeader: sigHeader,
        timestampHeader: tsHeader,
        rawBody,
        toleranceSeconds: hmacToleranceSeconds,
        nowMs: nowFn(),
      });
      if (hmacCheck.ok) {
        return { allowed: true };
      }
      if (!config.sharedSecret || sigHeader !== undefined) {
        return { allowed: false, reason: hmacCheck.reason ?? 'Invalid HMAC signature' };
      }
    }

    if (config.sharedSecret && sharedHeader !== undefined) {
      if (timingSafeStringEqual(sharedHeader, config.sharedSecret)) {
        return { allowed: true };
      }
      return { allowed: false, reason: 'Invalid X-Webhook-Secret header' };
    }

    return {
      allowed: false,
      reason: config.hmacSecret
        ? 'Unauthorized: missing valid X-Signature-256 / X-Webhook-Timestamp signature'
        : 'Unauthorized: invalid X-Webhook-Secret header',
    };
  };

  const server = createServer(async (req, res) => {
    const startedMs = Date.now();
    const method = req.method ?? 'GET';
    const requestId = getSingleHeader(req, 'x-request-id')?.trim() || randomUUID();
    const parsedUrl = new URL(req.url ?? '/', 'http://localhost');
    const pathname = parsedUrl.pathname;
    const baseHeaders = { 'x-request-id': requestId };

    const finishJson = (statusCode: number, body: unknown, extraHeaders: Record<string, string> = {}) => {
      const durationMs = Date.now() - startedMs;
      metrics.recordHttpRequest(method, pathname, statusCode, durationMs);
      logger.info('http_request', {
        requestId,
        method,
        route: pathname,
        status: statusCode,
        durationMs,
      });
      sendJson(res, statusCode, body, { ...baseHeaders, ...extraHeaders });
    };

    try {
      if (method === 'GET' && pathname === '/health') {
        const dbHealth = config.checkStorageHealth ? config.checkStorageHealth() : { writable: true };
        const dlqPendingCount = dbHealth.writable ? await config.dlq.countPending() : -1;
        const statusCode = dbHealth.writable ? 200 : 503;

        return finishJson(statusCode, {
          status: dbHealth.writable ? 'ok' : 'degraded',
          service: 'lead-crm-agent',
          uptimeSeconds: Math.round((Date.now() - startedAtMs) / 1000),
          storage: dbHealth,
          dlqPendingCount,
          ...(config.adapters ? { adapters: config.adapters } : {}),
        });
      }

      if (method === 'GET' && pathname === '/metrics') {
        const adminCheck = verifyAdminAccess(req);
        if (!adminCheck.allowed) {
          return finishJson(adminCheck.status, { error: adminCheck.message, requestId });
        }

        const dlqPendingCount = await config.dlq.countPending();
        const wantsProm =
          parsedUrl.searchParams.get('format') === 'prometheus' ||
          (getSingleHeader(req, 'accept') ?? '').includes('text/plain');

        if (wantsProm) {
          const durationMs = Date.now() - startedMs;
          metrics.recordHttpRequest(method, pathname, 200, durationMs);
          return sendText(
            res,
            200,
            'text/plain; version=0.0.4; charset=utf-8',
            metrics.toPrometheusText(dlqPendingCount),
            baseHeaders,
          );
        }

        return finishJson(200, {
          ...metrics.snapshot(),
          dlqPendingCount,
        });
      }

      if (method === 'POST' && pathname === '/webhooks/leads') {
        const rawBody = await readRawBody(req, maxBodyBytes);
        const webhookAuth = verifyWebhookAccess(req, rawBody);
        if (!webhookAuth.allowed) {
          return finishJson(401, {
            error: webhookAuth.reason ?? 'Unauthorized',
            requestId,
          });
        }

        const parsedBody: unknown = rawBody.trim().length > 0 ? JSON.parse(rawBody) : {};
        const headerKey = getSingleHeader(req, 'x-idempotency-key');
        const notificationMode = parseNotificationModeHeader(
          getSingleHeader(req, 'x-notification-mode'),
        );

        const result = await config.pipeline.process(parsedBody, headerKey, {
          requestId,
          ...(notificationMode ? { notificationMode } : {}),
        });
        const code = result.status === 'dlq_queued' ? 202 : 200;
        return finishJson(code, result);
      }

      if (method === 'GET' && pathname === '/dlq') {
        const adminCheck = verifyAdminAccess(req);
        if (!adminCheck.allowed) {
          return finishJson(adminCheck.status, { error: adminCheck.message, requestId });
        }

        const statusFilter = parsedUrl.searchParams.get('status');
        const entries = await config.dlq.list(
          statusFilter === 'pending' || statusFilter === 'replaying' || statusFilter === 'replayed'
            ? { status: statusFilter }
            : {},
        );
        return finishJson(200, { count: entries.length, entries });
      }

      if (method === 'POST' && pathname === '/dlq/replay') {
        const adminCheck = verifyAdminAccess(req);
        if (!adminCheck.allowed) {
          return finishJson(adminCheck.status, { error: adminCheck.message, requestId });
        }

        const rawBody = await readRawBody(req, maxBodyBytes);
        const parsedBody: unknown = rawBody.trim().length > 0 ? JSON.parse(rawBody) : {};
        if (parsedBody === null || typeof parsedBody !== 'object' || Array.isArray(parsedBody)) {
          return finishJson(400, {
            error: 'Invalid replay options: expected JSON object',
            requestId,
          });
        }
        const bodyObj = parsedBody as {
          includePermanent?: unknown;
          limit?: unknown;
        };
        const includePermanent =
          bodyObj.includePermanent === true ||
          parsedUrl.searchParams.get('includePermanent') === 'true';
        const limit =
          typeof bodyObj.limit === 'number' && Number.isInteger(bodyObj.limit) && bodyObj.limit > 0
            ? bodyObj.limit
            : undefined;

        const summary = await config.pipeline.replayDeadLetters({
          includePermanent,
          ...(limit !== undefined ? { limit } : {}),
        });
        return finishJson(200, summary);
      }

      return finishJson(404, { error: 'Not found', requestId });
    } catch (err) {
      if (err instanceof PayloadTooLargeError) {
        return finishJson(413, { error: err.message, requestId });
      }
      if (err instanceof InvalidIdempotencyKeyError) {
        return finishJson(400, { error: err.message, requestId });
      }
      if (err instanceof ZodError) {
        return finishJson(400, {
          error: 'Validation failed',
          requestId,
          issues: err.issues.map((i) => ({ path: i.path.join('.'), message: i.message })),
        });
      }
      if (err instanceof SyntaxError) {
        return finishJson(400, { error: 'Invalid JSON request body', requestId });
      }
      if (err instanceof IdempotencyConflictError) {
        return finishJson(409, { error: err.message, requestId });
      }
      if (err instanceof IdempotencyInProgressError) {
        return finishJson(
          429,
          {
            error: err.message,
            ...(err.lockedUntil ? { lockedUntil: err.lockedUntil } : {}),
            requestId,
          },
          { 'retry-after': '2' },
        );
      }

      logger.error('unhandled_server_error', {
        requestId,
        method,
        route: pathname,
        error: err instanceof Error ? err.message : String(err),
        stack: err instanceof Error ? err.stack : undefined,
      });
      return finishJson(500, {
        error: 'Internal server error',
        requestId,
      });
    }
  });

  server.requestTimeout = 30_000;
  server.headersTimeout = 10_000;
  server.keepAliveTimeout = 5_000;

  return server;
}

export interface BuiltRuntime {
  pipeline: LeadQualificationPipeline;
  dlq: DlqStore;
  storage: SqliteStorage;
  logger: StructuredLogger;
  metrics: WorkerMetrics;
  serverConfig: ServerConfig;
  host: string;
  port: number;
}

export function buildPipelineFromEnv(env: NodeJS.ProcessEnv = process.env): BuiltRuntime {
  const cfg = loadRuntimeConfig(env);
  const logger = new NdjsonLogger(cfg.logLevel);
  const metrics = new WorkerMetrics();

  const storage = new SqliteStorage({
    dbPath: cfg.sqliteDbPath,
    ttlMs: cfg.idempotencyTtlSeconds * 1000,
    lockTtlMs: cfg.idempotencyLockTtlSeconds * 1000,
  });

  const enricher = new HybridLeadEnricher({
    ...(cfg.enrichmentApiUrl ? { externalEndpoint: cfg.enrichmentApiUrl } : {}),
    ...(cfg.enrichmentApiKey ? { apiKey: cfg.enrichmentApiKey } : {}),
    logger,
  });

  const scorer = cfg.geminiApiKey
    ? new GeminiLeadScorer({
        apiKey: cfg.geminiApiKey,
        model: cfg.geminiModel,
        timeoutMs: cfg.geminiTimeoutMs,
        logger,
      })
    : new DeterministicRuleScorer();

  const crm = cfg.hubspotAccessToken
    ? new HubSpotCrmDestination({
        accessToken: cfg.hubspotAccessToken,
        baseUrl: cfg.hubspotBaseUrl,
        enableCustomProperties: cfg.hubspotEnableCustomProperties,
      })
    : new InMemoryCrmDestination();

  const slack = cfg.slackWebhookUrl
    ? new WebhookSlackNotifier(cfg.slackWebhookUrl)
    : cfg.notificationMode === 'worker'
      ? new InMemorySlackNotifier()
      : undefined;

  const pipeline = new LeadQualificationPipeline({
    idempotencyStore: storage.idempotencyStore,
    enricher,
    scorer,
    crm,
    ...(slack ? { slack } : {}),
    dlq: storage.dlqStore,
    notificationMode: cfg.notificationMode,
    logger,
    metrics,
  });

  const webhookAuth: AdapterHealthSummary['webhookAuth'] =
    cfg.webhookHmacSecret && cfg.webhookSharedSecret
      ? 'hmac_and_shared_secret'
      : cfg.webhookHmacSecret
        ? 'hmac'
        : cfg.webhookSharedSecret
          ? 'shared_secret'
          : 'unauthenticated_dev';

  const adminAuth: AdapterHealthSummary['adminAuth'] = cfg.adminApiKey
    ? 'api_key'
    : webhookAuth !== 'unauthenticated_dev'
      ? 'blocked_missing_admin_key'
      : 'unauthenticated_dev';

  const adapters: AdapterHealthSummary = {
    storage: 'sqlite_wal',
    scorer: cfg.geminiApiKey ? `gemini (${cfg.geminiModel})` : 'deterministic',
    crm: cfg.hubspotAccessToken
      ? `hubspot_v3 (customProps=${cfg.hubspotEnableCustomProperties})`
      : 'in_memory',
    slack: cfg.slackWebhookUrl
      ? 'slack_webhook'
      : cfg.notificationMode === 'worker'
        ? 'in_memory'
        : 'delegated_to_n8n',
    enricher: cfg.enrichmentApiUrl ? 'http_enrichment_api+heuristic' : 'heuristic',
    notificationMode: cfg.notificationMode,
    webhookAuth,
    adminAuth,
  };

  const serverConfig: ServerConfig = {
    pipeline,
    dlq: storage.dlqStore,
    ...(cfg.webhookHmacSecret ? { hmacSecret: cfg.webhookHmacSecret } : {}),
    ...(cfg.webhookSharedSecret ? { sharedSecret: cfg.webhookSharedSecret } : {}),
    ...(cfg.adminApiKey ? { adminApiKey: cfg.adminApiKey } : {}),
    logger,
    metrics,
    checkStorageHealth: () => storage.checkHealth(),
    adapters,
  };

  return {
    pipeline,
    dlq: storage.dlqStore,
    storage,
    logger,
    metrics,
    serverConfig,
    host: cfg.host,
    port: cfg.port,
  };
}

/**
 * Attaches SIGTERM / SIGINT handlers to drain active HTTP connections and close SQLite WAL cleanly.
 */
export function attachGracefulShutdown(
  server: Server,
  onShutdown: () => void,
  logger: StructuredLogger = noopLogger,
  drainTimeoutMs: number = 10_000,
): () => void {
  let shuttingDown = false;

  const handleSignal = (signal: NodeJS.Signals) => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info('server_shutdown_started', { signal });

    const forceTimer = setTimeout(() => {
      logger.error('server_shutdown_forced_timeout', { drainTimeoutMs });
      onShutdown();
      process.exit(1);
    }, drainTimeoutMs);
    forceTimer.unref();

    server.close((err) => {
      clearTimeout(forceTimer);
      onShutdown();
      if (err) {
        logger.error('server_shutdown_error', { error: err.message });
        process.exit(1);
      }
      logger.info('server_shutdown_complete', { signal });
      process.exit(0);
    });
  };

  process.on('SIGTERM', handleSignal);
  process.on('SIGINT', handleSignal);

  return () => {
    process.off('SIGTERM', handleSignal);
    process.off('SIGINT', handleSignal);
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  loadEnvFileIfPresent();
  const runtime = buildPipelineFromEnv();
  const server = createLeadServer(runtime.serverConfig);

  attachGracefulShutdown(server, () => runtime.storage.close(), runtime.logger);

  server.listen(runtime.port, runtime.host, () => {
    runtime.logger.info('server_listening', {
      url: `http://${runtime.host}:${runtime.port}`,
      adapters: runtime.serverConfig.adapters,
    });
  });
}
