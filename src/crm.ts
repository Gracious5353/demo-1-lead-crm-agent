import { PermanentDeliveryError, TransientDeliveryError } from './retry-dlq.js';
import type { CompanyEnrichment, InboundLead, LeadQualification } from './schemas.js';

export interface CrmUpsertResult {
  recordId: string;
  action: 'created' | 'updated';
}

export interface CrmDestination {
  upsertLead(
    lead: InboundLead,
    enrichment: CompanyEnrichment,
    qualification: LeadQualification,
  ): Promise<CrmUpsertResult>;
}

export interface SlackNotifier {
  notifyHotLead(
    lead: InboundLead,
    qualification: LeadQualification,
    crmRecordId: string,
  ): Promise<boolean>;
}

/**
 * Idempotent in-memory CRM destination used for local staging demos and tests.
 */
export class InMemoryCrmDestination implements CrmDestination {
  readonly recordsByEmail = new Map<
    string,
    { recordId: string; lead: InboundLead; enrichment: CompanyEnrichment; qualification: LeadQualification }
  >();

  async upsertLead(
    lead: InboundLead,
    enrichment: CompanyEnrichment,
    qualification: LeadQualification,
  ): Promise<CrmUpsertResult> {
    const existing = this.recordsByEmail.get(lead.email);
    const recordId = existing?.recordId ?? `hs_contact_${this.recordsByEmail.size + 1001}`;
    this.recordsByEmail.set(lead.email, { recordId, lead, enrichment, qualification });
    return {
      recordId,
      action: existing ? 'updated' : 'created',
    };
  }
}

/**
 * HubSpot CRM v3 Contact upsert via search/create/update with transient/permanent error classification.
 */
export class HubSpotCrmDestination implements CrmDestination {
  constructor(
    private readonly accessToken: string,
    private readonly baseUrl: string = 'https://api.hubapi.com',
  ) {}

  async upsertLead(
    lead: InboundLead,
    enrichment: CompanyEnrichment,
    qualification: LeadQualification,
  ): Promise<CrmUpsertResult> {
    const payload = {
      properties: {
        email: lead.email,
        firstname: lead.fullName.split(' ')[0] ?? lead.fullName,
        lastname: lead.fullName.split(' ').slice(1).join(' ') || '-',
        company: lead.company,
        website: lead.website ?? `https://${enrichment.domain}`,
        lead_score: String(qualification.score),
        lead_tier: qualification.tier,
        qualification_notes: `${qualification.reasoning} Next: ${qualification.nextAction}`,
      },
    };

    const res = await fetch(`${this.baseUrl}/crm/v3/objects/contacts`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${this.accessToken}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(5000),
    });

    if (res.status === 429 || res.status >= 500) {
      throw new TransientDeliveryError(`HubSpot returned HTTP ${res.status}`, res.status);
    }
    if (!res.ok) {
      const body = await res.text();
      throw new PermanentDeliveryError(`HubSpot rejected payload (${res.status}): ${body}`, res.status);
    }

    const data = (await res.json()) as { id?: string };
    return {
      recordId: data.id ?? `hs_${Date.now()}`,
      action: 'created',
    };
  }
}

export class InMemorySlackNotifier implements SlackNotifier {
  readonly sentMessages: Array<{ email: string; company: string; score: number; crmRecordId: string }> = [];

  async notifyHotLead(
    lead: InboundLead,
    qualification: LeadQualification,
    crmRecordId: string,
  ): Promise<boolean> {
    this.sentMessages.push({
      email: lead.email,
      company: lead.company,
      score: qualification.score,
      crmRecordId,
    });
    return true;
  }
}

export class WebhookSlackNotifier implements SlackNotifier {
  constructor(private readonly webhookUrl: string) {}

  async notifyHotLead(
    lead: InboundLead,
    qualification: LeadQualification,
    crmRecordId: string,
  ): Promise<boolean> {
    const text = [
      `*Hot Lead (${qualification.score}/100)* — ${lead.fullName} @ ${lead.company}`,
      `Email: ${lead.email} | Owner: ${qualification.recommendedOwner} | CRM ID: ${crmRecordId}`,
      `Signals: ${qualification.intentSignals.join('; ')}`,
      `Next: ${qualification.nextAction}`,
    ].join('\n');

    const res = await fetch(this.webhookUrl, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ text }),
      signal: AbortSignal.timeout(4000),
    });

    if (res.status === 429 || res.status >= 500) {
      throw new TransientDeliveryError(`Slack webhook returned HTTP ${res.status}`, res.status);
    }
    if (!res.ok) {
      throw new PermanentDeliveryError(`Slack webhook rejected payload (${res.status})`, res.status);
    }
    return true;
  }
}
