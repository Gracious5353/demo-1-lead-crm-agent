import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';

export type NotificationMode = 'worker' | 'n8n' | 'disabled';

export interface WorkerRuntimeConfig {
  port: number;
  host: string;
  sqliteDbPath: string;
  idempotencyTtlSeconds: number;
  idempotencyLockTtlSeconds: number;
  geminiApiKey?: string;
  geminiModel: string;
  geminiTimeoutMs: number;
  enrichmentApiUrl?: string;
  enrichmentApiKey?: string;
  hubspotAccessToken?: string;
  hubspotBaseUrl: string;
  hubspotEnableCustomProperties: boolean;
  slackWebhookUrl?: string;
  notificationMode: NotificationMode;
  webhookHmacSecret?: string;
  webhookSharedSecret?: string;
  adminApiKey?: string;
  logLevel: 'debug' | 'info' | 'warn' | 'error' | 'silent';
}

function parseBoolEnv(raw: string | undefined): boolean {
  if (!raw) return false;
  const normalized = raw.trim().toLowerCase();
  return normalized === 'true' || normalized === '1' || normalized === 'yes';
}

function parsePositiveInt(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function parseNotificationMode(raw: string | undefined): NotificationMode {
  const normalized = raw?.trim().toLowerCase();
  if (normalized === 'n8n' || normalized === 'disabled' || normalized === 'worker') {
    return normalized;
  }
  return 'worker';
}

function parseLogLevel(raw: string | undefined): WorkerRuntimeConfig['logLevel'] {
  const normalized = raw?.trim().toLowerCase();
  if (
    normalized === 'debug' ||
    normalized === 'info' ||
    normalized === 'warn' ||
    normalized === 'error' ||
    normalized === 'silent'
  ) {
    return normalized;
  }
  return 'info';
}

/**
 * Loads key=value pairs from `.env` without overriding existing `process.env` variables.
 * Uses Node's built-in `process.loadEnvFile` when available, with a safe zero-dep fallback.
 */
export function loadEnvFileIfPresent(envPath: string = '.env'): boolean {
  const resolved = path.resolve(envPath);
  if (!existsSync(resolved)) {
    return false;
  }

  if (typeof process.loadEnvFile === 'function') {
    process.loadEnvFile(resolved);
    return true;
  }

  const content = readFileSync(resolved, 'utf8');
  for (const rawLine of content.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;
    const eqIndex = line.indexOf('=');
    if (eqIndex <= 0) continue;
    const key = line.slice(0, eqIndex).trim().replace(/^export\s+/, '');
    if (!key || process.env[key] !== undefined) continue;
    let value = line.slice(eqIndex + 1).trim();
    if (
      (value.startsWith('"') && value.endsWith('"')) ||
      (value.startsWith("'") && value.endsWith("'"))
    ) {
      value = value.slice(1, -1);
    }
    process.env[key] = value;
  }
  return true;
}

/**
 * Reads and normalizes runtime configuration from an env map (defaults to `process.env`).
 */
export function loadRuntimeConfig(env: NodeJS.ProcessEnv = process.env): WorkerRuntimeConfig {
  const hubspotCustomFlag =
    parseBoolEnv(env.HUBSPOT_ENABLE_CUSTOM_PROPERTIES) ||
    parseBoolEnv(env.HUBSPOT_CUSTOM_PROPERTIES);

  const trimOptional = (val: string | undefined): string | undefined => {
    const trimmed = val?.trim();
    return trimmed && trimmed.length > 0 ? trimmed : undefined;
  };

  const geminiApiKey = trimOptional(env.GEMINI_API_KEY);
  const enrichmentApiUrl = trimOptional(env.ENRICHMENT_API_URL);
  const enrichmentApiKey = trimOptional(env.ENRICHMENT_API_KEY);
  const hubspotAccessToken = trimOptional(env.HUBSPOT_ACCESS_TOKEN);
  const slackWebhookUrl = trimOptional(env.SLACK_WEBHOOK_URL);
  const webhookHmacSecret = trimOptional(env.WEBHOOK_HMAC_SECRET);
  const webhookSharedSecret = trimOptional(env.WEBHOOK_SHARED_SECRET);
  const adminApiKey = trimOptional(env.ADMIN_API_KEY);

  return {
    port: parsePositiveInt(env.PORT, 3001),
    host: trimOptional(env.HOST) ?? '127.0.0.1',
    sqliteDbPath: trimOptional(env.SQLITE_DB_PATH) ?? '.data/lead-worker.sqlite',
    idempotencyTtlSeconds: parsePositiveInt(env.IDEMPOTENCY_TTL_SECONDS, 86_400),
    idempotencyLockTtlSeconds: parsePositiveInt(env.IDEMPOTENCY_LOCK_TTL_SECONDS, 60),
    ...(geminiApiKey ? { geminiApiKey } : {}),
    geminiModel: trimOptional(env.GEMINI_MODEL) ?? 'gemini-4-hydrogen',
    geminiTimeoutMs: parsePositiveInt(env.GEMINI_TIMEOUT_MS, 6_000),
    ...(enrichmentApiUrl ? { enrichmentApiUrl } : {}),
    ...(enrichmentApiKey ? { enrichmentApiKey } : {}),
    ...(hubspotAccessToken ? { hubspotAccessToken } : {}),
    hubspotBaseUrl: trimOptional(env.HUBSPOT_BASE_URL) ?? 'https://api.hubapi.com',
    hubspotEnableCustomProperties: hubspotCustomFlag,
    ...(slackWebhookUrl ? { slackWebhookUrl } : {}),
    notificationMode: parseNotificationMode(env.NOTIFICATION_MODE),
    ...(webhookHmacSecret ? { webhookHmacSecret } : {}),
    ...(webhookSharedSecret ? { webhookSharedSecret } : {}),
    ...(adminApiKey ? { adminApiKey } : {}),
    logLevel: parseLogLevel(env.LOG_LEVEL),
  };
}
