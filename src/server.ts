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
import {
  FileIdempotencyStore,
  IdempotencyConflictError,
  IdempotencyInProgressError,
} from './idempotency.js';
import { LeadQualificationPipeline } from './pipeline.js';
import { DeadLetterQueue } from './retry-dlq.js';
import { DeterministicRuleScorer, GeminiLeadScorer } from './scorer.js';

function sendJson(res: ServerResponse, statusCode: number, body: unknown): void {
  res.writeHead(statusCode, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body, null, 2));
}

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
  }
  const raw = Buffer.concat(chunks).toString('utf8');
  return raw ? JSON.parse(raw) : {};
}

export interface ServerConfig {
  pipeline: LeadQualificationPipeline;
  dlq: DeadLetterQueue;
  sharedSecret?: string;
}

/**
 * Creates the HTTP server consumed by n8n Webhook / HTTP Request nodes.
 */
export function createLeadServer(config: ServerConfig): Server {
  return createServer(async (req, res) => {
    const method = req.method ?? 'GET';
    const url = req.url ?? '/';

    if (method === 'GET' && url === '/health') {
      return sendJson(res, 200, { status: 'ok', service: 'lead-crm-agent' });
    }

    if (config.sharedSecret && req.headers['x-webhook-secret'] !== config.sharedSecret) {
      return sendJson(res, 401, { error: 'Unauthorized: invalid x-webhook-secret header' });
    }

    try {
      if (method === 'POST' && url === '/webhooks/leads') {
        const body = await readJsonBody(req);
        const headerKey =
          typeof req.headers['x-idempotency-key'] === 'string'
            ? req.headers['x-idempotency-key']
            : undefined;
        const result = await config.pipeline.process(body, headerKey);
        const code = result.status === 'dlq_queued' ? 202 : 200;
        return sendJson(res, code, result);
      }

      if (method === 'GET' && url === '/dlq') {
        const entries = await config.dlq.list();
        return sendJson(res, 200, { count: entries.length, entries });
      }

      if (method === 'POST' && url === '/dlq/replay') {
        const summary = await config.pipeline.replayDeadLetters();
        return sendJson(res, 200, summary);
      }

      return sendJson(res, 404, { error: 'Not found' });
    } catch (err) {
      if (err instanceof ZodError) {
        return sendJson(res, 400, {
          error: 'Validation failed',
          issues: err.issues.map((i) => ({ path: i.path.join('.'), message: i.message })),
        });
      }
      if (err instanceof SyntaxError) {
        return sendJson(res, 400, { error: 'Invalid JSON request body' });
      }
      if (err instanceof IdempotencyConflictError) {
        return sendJson(res, 409, { error: err.message });
      }
      if (err instanceof IdempotencyInProgressError) {
        return sendJson(res, 429, { error: err.message });
      }
      return sendJson(res, 500, { error: err instanceof Error ? err.message : 'Internal server error' });
    }
  });
}

export function buildPipelineFromEnv(): { pipeline: LeadQualificationPipeline; dlq: DeadLetterQueue } {
  const idempotencyPath = process.env.IDEMPOTENCY_STORE_PATH ?? '.data/idempotency.json';
  const dlqPath = process.env.DLQ_FILE_PATH ?? '.data/dead-letter-queue.jsonl';

  const idempotencyStore = new FileIdempotencyStore(idempotencyPath);
  const dlq = new DeadLetterQueue(dlqPath);
  const enricher = new HybridLeadEnricher(process.env.ENRICHMENT_API_URL || undefined);
  const scorer = process.env.GEMINI_API_KEY
    ? new GeminiLeadScorer(process.env.GEMINI_API_KEY, process.env.GEMINI_MODEL || 'gemini-4-hydrogen')
    : new DeterministicRuleScorer();
  const crm = process.env.HUBSPOT_ACCESS_TOKEN
    ? new HubSpotCrmDestination(process.env.HUBSPOT_ACCESS_TOKEN)
    : new InMemoryCrmDestination();
  const slack = process.env.SLACK_WEBHOOK_URL
    ? new WebhookSlackNotifier(process.env.SLACK_WEBHOOK_URL)
    : new InMemorySlackNotifier();

  return {
    pipeline: new LeadQualificationPipeline({ idempotencyStore, enricher, scorer, crm, slack, dlq }),
    dlq,
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const port = Number(process.env.PORT ?? 3001);
  const host = process.env.HOST ?? '127.0.0.1';
  const { pipeline, dlq } = buildPipelineFromEnv();
  const server = createLeadServer({
    pipeline,
    dlq,
    ...(process.env.WEBHOOK_SHARED_SECRET ? { sharedSecret: process.env.WEBHOOK_SHARED_SECRET } : {}),
  });
  server.listen(port, host, () => {
    console.log(`Lead CRM worker listening on http://${host}:${port}`);
  });
}
