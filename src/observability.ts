export type LogLevel = 'debug' | 'info' | 'warn' | 'error' | 'silent';

export interface LogRecord {
  timestamp: string;
  level: Exclude<LogLevel, 'silent'>;
  event: string;
  [key: string]: unknown;
}

const LEVEL_WEIGHT: Record<LogLevel, number> = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
  silent: 100,
};

export interface StructuredLogger {
  debug(event: string, fields?: Record<string, unknown>): void;
  info(event: string, fields?: Record<string, unknown>): void;
  warn(event: string, fields?: Record<string, unknown>): void;
  error(event: string, fields?: Record<string, unknown>): void;
}

export class NdjsonLogger implements StructuredLogger {
  constructor(
    private readonly minLevel: LogLevel = 'info',
    private readonly writer: (line: string, level: Exclude<LogLevel, 'silent'>) => void = (line, level) => {
      if (level === 'error' || level === 'warn') {
        process.stderr.write(`${line}\n`);
      } else {
        process.stdout.write(`${line}\n`);
      }
    },
  ) {}

  private emit(level: Exclude<LogLevel, 'silent'>, event: string, fields?: Record<string, unknown>): void {
    if (LEVEL_WEIGHT[level] < LEVEL_WEIGHT[this.minLevel]) {
      return;
    }
    const record: LogRecord = {
      timestamp: new Date().toISOString(),
      level,
      event,
      ...fields,
    };
    this.writer(JSON.stringify(record), level);
  }

  debug(event: string, fields?: Record<string, unknown>): void {
    this.emit('debug', event, fields);
  }

  info(event: string, fields?: Record<string, unknown>): void {
    this.emit('info', event, fields);
  }

  warn(event: string, fields?: Record<string, unknown>): void {
    this.emit('warn', event, fields);
  }

  error(event: string, fields?: Record<string, unknown>): void {
    this.emit('error', event, fields);
  }
}

export const noopLogger: StructuredLogger = {
  debug() {},
  info() {},
  warn() {},
  error() {},
};

export interface MetricsSnapshot {
  uptimeSeconds: number;
  requestsTotal: Record<string, number>;
  leadsProcessedTotal: Record<string, number>;
  leadsByTier: Record<string, number>;
  leadsByScorer: Record<string, number>;
  crmUpsertsTotal: Record<string, number>;
  slackNotificationsTotal: Record<string, number>;
  dlqEnqueuedTotal: Record<string, number>;
  dlqReplayedTotal: Record<string, number>;
  requestDurationMs: {
    count: number;
    sum: number;
    avg: number;
    max: number;
  };
}

function incrementMap(map: Map<string, number>, key: string, delta: number = 1): void {
  map.set(key, (map.get(key) ?? 0) + delta);
}

function mapToRecord(map: Map<string, number>): Record<string, number> {
  const out: Record<string, number> = {};
  for (const [key, value] of map.entries()) {
    out[key] = value;
  }
  return out;
}

function escapePromLabel(val: string): string {
  return val.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
}

/**
 * In-process observability counters exported as JSON or Prometheus text format via GET /metrics.
 */
export class WorkerMetrics {
  private readonly startedAtMs = Date.now();
  private readonly requestsTotal = new Map<string, number>();
  private readonly leadsProcessedTotal = new Map<string, number>();
  private readonly leadsByTier = new Map<string, number>();
  private readonly leadsByScorer = new Map<string, number>();
  private readonly crmUpsertsTotal = new Map<string, number>();
  private readonly slackNotificationsTotal = new Map<string, number>();
  private readonly dlqEnqueuedTotal = new Map<string, number>();
  private readonly dlqReplayedTotal = new Map<string, number>();
  private durationCount = 0;
  private durationSumMs = 0;
  private durationMaxMs = 0;

  recordHttpRequest(method: string, route: string, statusCode: number, durationMs: number): void {
    incrementMap(this.requestsTotal, `${method} ${route} ${statusCode}`);
    this.durationCount += 1;
    this.durationSumMs += durationMs;
    if (durationMs > this.durationMaxMs) {
      this.durationMaxMs = durationMs;
    }
  }

  recordLeadOutcome(status: string, tier: string, scoredBy: string): void {
    incrementMap(this.leadsProcessedTotal, status);
    incrementMap(this.leadsByTier, tier);
    incrementMap(this.leadsByScorer, scoredBy);
  }

  recordCrmUpsert(outcome: 'success' | 'transient_error' | 'permanent_error'): void {
    incrementMap(this.crmUpsertsTotal, outcome);
  }

  recordSlackNotification(status: 'sent' | 'failed' | 'skipped'): void {
    incrementMap(this.slackNotificationsTotal, status);
  }

  recordDlqEnqueued(errorType: 'transient_exhausted' | 'permanent'): void {
    incrementMap(this.dlqEnqueuedTotal, errorType);
  }

  recordDlqReplay(replayedCount: number, failedCount: number): void {
    if (replayedCount > 0) incrementMap(this.dlqReplayedTotal, 'replayed', replayedCount);
    if (failedCount > 0) incrementMap(this.dlqReplayedTotal, 'failed', failedCount);
  }

  snapshot(): MetricsSnapshot {
    return {
      uptimeSeconds: Math.round((Date.now() - this.startedAtMs) / 1000),
      requestsTotal: mapToRecord(this.requestsTotal),
      leadsProcessedTotal: mapToRecord(this.leadsProcessedTotal),
      leadsByTier: mapToRecord(this.leadsByTier),
      leadsByScorer: mapToRecord(this.leadsByScorer),
      crmUpsertsTotal: mapToRecord(this.crmUpsertsTotal),
      slackNotificationsTotal: mapToRecord(this.slackNotificationsTotal),
      dlqEnqueuedTotal: mapToRecord(this.dlqEnqueuedTotal),
      dlqReplayedTotal: mapToRecord(this.dlqReplayedTotal),
      requestDurationMs: {
        count: this.durationCount,
        sum: Math.round(this.durationSumMs * 100) / 100,
        avg:
          this.durationCount > 0
            ? Math.round((this.durationSumMs / this.durationCount) * 100) / 100
            : 0,
        max: Math.round(this.durationMaxMs * 100) / 100,
      },
    };
  }

  toPrometheusText(dlqPendingDepth: number): string {
    const snap = this.snapshot();
    const lines: string[] = [
      '# HELP lead_worker_uptime_seconds Worker process uptime in seconds.',
      '# TYPE lead_worker_uptime_seconds gauge',
      `lead_worker_uptime_seconds ${snap.uptimeSeconds}`,
      '# HELP lead_worker_dlq_pending Current number of pending entries in the dead-letter queue.',
      '# TYPE lead_worker_dlq_pending gauge',
      `lead_worker_dlq_pending ${dlqPendingDepth}`,
      '# HELP lead_worker_http_requests_total Total HTTP requests handled.',
      '# TYPE lead_worker_http_requests_total counter',
    ];

    for (const [key, count] of Object.entries(snap.requestsTotal)) {
      const [method = 'GET', route = '/', status = '200'] = key.split(' ');
      lines.push(
        `lead_worker_http_requests_total{method="${escapePromLabel(method)}",route="${escapePromLabel(route)}",status="${escapePromLabel(status)}"} ${count}`,
      );
    }

    lines.push(
      '# HELP lead_worker_leads_total Total leads processed by final status.',
      '# TYPE lead_worker_leads_total counter',
    );
    for (const [status, count] of Object.entries(snap.leadsProcessedTotal)) {
      lines.push(`lead_worker_leads_total{status="${escapePromLabel(status)}"} ${count}`);
    }

    lines.push(
      '# HELP lead_worker_leads_scored_total Total leads scored by scorer engine.',
      '# TYPE lead_worker_leads_scored_total counter',
    );
    for (const [scorer, count] of Object.entries(snap.leadsByScorer)) {
      lines.push(`lead_worker_leads_scored_total{scored_by="${escapePromLabel(scorer)}"} ${count}`);
    }

    lines.push(
      '# HELP lead_worker_slack_notifications_total Slack notification delivery outcomes.',
      '# TYPE lead_worker_slack_notifications_total counter',
    );
    for (const [status, count] of Object.entries(snap.slackNotificationsTotal)) {
      lines.push(`lead_worker_slack_notifications_total{status="${escapePromLabel(status)}"} ${count}`);
    }

    lines.push(
      '# HELP lead_worker_http_request_duration_ms_sum Sum of HTTP request durations in milliseconds.',
      '# TYPE lead_worker_http_request_duration_ms_sum counter',
      `lead_worker_http_request_duration_ms_sum ${snap.requestDurationMs.sum}`,
      '# HELP lead_worker_http_request_duration_ms_count Total timed HTTP requests.',
      '# TYPE lead_worker_http_request_duration_ms_count counter',
      `lead_worker_http_request_duration_ms_count ${snap.requestDurationMs.count}`,
    );

    return `${lines.join('\n')}\n`;
  }
}
