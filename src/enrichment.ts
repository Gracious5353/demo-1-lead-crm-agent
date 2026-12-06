import { CompanyEnrichmentSchema, type CompanyEnrichment, type InboundLead } from './schemas.js';

const FREE_EMAIL_DOMAINS = new Set([
  'gmail.com',
  'yahoo.com',
  'hotmail.com',
  'outlook.com',
  'icloud.com',
  'proton.me',
  'protonmail.com',
  'aol.com',
]);

function extractDomain(lead: InboundLead): string {
  if (lead.website) {
    try {
      return new URL(lead.website).hostname.replace(/^www\./, '').toLowerCase();
    } catch {
      // Fall back to email domain if website URL is malformed after validation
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

/**
 * Enriches lead domain, firmographic band, and intent indicators with an optional
 * external enrichment endpoint hook and deterministic offline fallback.
 */
export class HybridLeadEnricher implements LeadEnricher {
  constructor(private readonly externalEndpoint?: string) {}

  async enrich(lead: InboundLead): Promise<CompanyEnrichment> {
    const emailDomain = (lead.email.split('@')[1] ?? '').toLowerCase();
    const isCorporateDomain = emailDomain.length > 0 && !FREE_EMAIL_DOMAINS.has(emailDomain);
    const domain = extractDomain(lead);

    if (this.externalEndpoint) {
      try {
        const res = await fetch(this.externalEndpoint, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ domain, company: lead.company }),
          signal: AbortSignal.timeout(2500),
        });
        if (res.ok) {
          const parsed = CompanyEnrichmentSchema.safeParse({
            ...(await res.json()),
            enrichedVia: 'http_enrichment_api',
          });
          if (parsed.success) {
            return parsed.data;
          }
        }
      } catch {
        // Fall through cleanly to local heuristic enrichment
      }
    }

    const signals: string[] = [];
    if (isCorporateDomain) signals.push(`Corporate domain verified (${emailDomain})`);
    else signals.push('Free email domain submitted');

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
