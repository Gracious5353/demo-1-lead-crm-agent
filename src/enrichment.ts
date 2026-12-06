import { noopLogger, type StructuredLogger } from './observability.js';
import { CompanyEnrichmentSchema, type CompanyEnrichment, type InboundLead } from './schemas.js';

export const FREE_EMAIL_DOMAINS = new Set([
  'gmail.com',
  'googlemail.com',
  'yahoo.com',
  'yahoo.co.uk',
  'yahoo.fr',
  'yahoo.de',
  'hotmail.com',
  'hotmail.co.uk',
  'outlook.com',
  'live.com',
  'msn.com',
  'icloud.com',
  'me.com',
  'mac.com',
  'proton.me',
  'protonmail.com',
  'pm.me',
  'aol.com',
  'gmx.com',
  'gmx.de',
  'gmx.net',
  'web.de',
  'yandex.com',
  'yandex.ru',
  'mail.com',
  'zoho.com',
  'fastmail.com',
  'tutanota.com',
  'tuta.io',
  'hey.com',
  'mailinator.com',
  'guerrillamail.com',
  'tempmail.com',
  '10minutemail.com',
]);

function extractDomain(lead: InboundLead): string {
  if (lead.website) {
    try {
      return new URL(lead.website).hostname.replace(/^www\./, '').toLowerCase();
    } catch {
      // Fall back to email domain if website URL cannot be parsed
    }
  }
  const parts = lead.email.split('@');
  return (parts[1] ?? 'unknown.local').toLowerCase();
}

function inferHeadcountBand(count?: number): CompanyEnrichment['estimatedHeadcountBand'] {
  if (!count || count <= 10) return '1-10';
  if (count <= 50) return '11-50';
  if (count <= 200) return '51-200';
  if (count <= 1000) return '201-1000';
  return '1000+';
}

function inferIndustry(company: string, message: string): string {
  const haystack = `${company} ${message}`.toLowerCase();
  if (/logistics|freight|supply|warehouse|shipping/.test(haystack)) return 'Logistics & Supply Chain';
  if (/agency|marketing|lead gen|outbound/.test(haystack)) return 'B2B Agency & Services';
  if (/clinic|health|patient|medical|dental/.test(haystack)) return 'Healthcare Operations';
  if (/fintech|accounting|invoice|erp|finance/.test(haystack)) return 'Finance & Accounting';
  if (/saas|software|platform|api|crm/.test(haystack)) return 'B2B SaaS';
  return 'General SMB / B2B';
}

export interface LeadEnricher {
  enrich(lead: InboundLead): Promise<CompanyEnrichment>;
}

export interface HybridLeadEnricherOptions {
  externalEndpoint?: string;
  apiKey?: string;
  timeoutMs?: number;
  fetchFn?: typeof fetch;
  logger?: StructuredLogger;
}

/**
 * Enriches lead domain, firmographic band, and intent indicators with an optional
 * authenticated HTTP enrichment endpoint and deterministic offline fallback.
 */
export class HybridLeadEnricher implements LeadEnricher {
  private readonly externalEndpoint: string | undefined;
  private readonly apiKey: string | undefined;
  private readonly timeoutMs: number;
  private readonly fetchFn: typeof fetch;
  private readonly logger: StructuredLogger;

  constructor(optionsOrEndpoint?: string | HybridLeadEnricherOptions) {
    if (typeof optionsOrEndpoint === 'string' || optionsOrEndpoint === undefined) {
      this.externalEndpoint = optionsOrEndpoint;
      this.apiKey = undefined;
      this.timeoutMs = 2500;
      this.fetchFn = fetch;
      this.logger = noopLogger;
    } else {
      this.externalEndpoint = optionsOrEndpoint.externalEndpoint;
      this.apiKey = optionsOrEndpoint.apiKey;
      this.timeoutMs = optionsOrEndpoint.timeoutMs ?? 2500;
      this.fetchFn = optionsOrEndpoint.fetchFn ?? fetch;
      this.logger = optionsOrEndpoint.logger ?? noopLogger;
    }
  }

  async enrich(lead: InboundLead): Promise<CompanyEnrichment> {
    const emailDomain = (lead.email.split('@')[1] ?? '').toLowerCase();
    const isCorporateDomain = emailDomain.length > 0 && !FREE_EMAIL_DOMAINS.has(emailDomain);
    const domain = extractDomain(lead);

    if (this.externalEndpoint) {
      try {
        const headers: Record<string, string> = {
          'content-type': 'application/json',
        };
        if (this.apiKey) {
          headers.authorization = `Bearer ${this.apiKey}`;
        }

        const res = await this.fetchFn(this.externalEndpoint, {
          method: 'POST',
          headers,
          body: JSON.stringify({ domain, company: lead.company }),
          signal: AbortSignal.timeout(this.timeoutMs),
        });

        if (res.ok) {
          const parsed = CompanyEnrichmentSchema.safeParse({
            ...(await res.json()),
            enrichedVia: 'http_enrichment_api',
          });
          if (parsed.success) {
            return parsed.data;
          }
          this.logger.warn('enrichment_api_invalid_schema', {
            domain,
            issueCount: parsed.error.issues.length,
          });
        } else {
          this.logger.warn('enrichment_api_http_error', {
            domain,
            statusCode: res.status,
          });
        }
      } catch (err) {
        this.logger.warn('enrichment_api_failed_fallback', {
          domain,
          reason: err instanceof Error ? err.message : String(err),
        });
      }
    }

    const signals: string[] = [];
    if (isCorporateDomain) signals.push(`Corporate domain verified (${emailDomain})`);
    else signals.push('Free or consumer email domain submitted');

    if (lead.employeesCount && lead.employeesCount >= 20) {
      signals.push(`Mid-market/SMB team size (${lead.employeesCount} employees)`);
    }
    if (lead.budgetUsd && lead.budgetUsd >= 2000) {
      signals.push(`Stated project budget ($${lead.budgetUsd.toLocaleString()})`);
    }
    if (/n8n|hubspot|salesforce|pipedrive|airtable|mcp|webhook|api/i.test(lead.message)) {
      signals.push('Mentions concrete CRM/automation stack');
    }
    if (/asap|this week|urgent|immediately|48h|deadline|bottleneck/i.test(lead.message)) {
      signals.push('Explicit timeline urgency');
    }

    return CompanyEnrichmentSchema.parse({
      domain,
      isCorporateDomain,
      estimatedIndustry: inferIndustry(lead.company, lead.message),
      estimatedHeadcountBand: inferHeadcountBand(lead.employeesCount),
      signals,
      enrichedVia: 'heuristic',
    });
  }
}
