import {
  parseRetryAfterMs,
  PermanentDeliveryError,
  TransientDeliveryError,
} from './retry-dlq.js';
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
 * Escapes Slack mrkdwn control characters (`&`, `<`, `>`) so untrusted lead fields
 * cannot inject `<!channel>`, `<!here>`, `<@U...>`, or spoofed hyperlinks.
 */
export function escapeSlackMrkdwn(input: string): string {
  return input.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

function splitFullName(fullName: string): { firstname: string; lastname?: string } {
  const parts = fullName.trim().split(/\s+/).filter(Boolean);
  const firstname = parts[0] ?? fullName.trim();
  const lastname = parts.slice(1).join(' ');
  return lastname ? { firstname, lastname } : { firstname };
}

function mapTierToHubSpotLeadStatus(tier: LeadQualification['tier']): string {
  switch (tier) {
    case 'hot':
      return 'OPEN';
    case 'warm':
      return 'NEW';
    case 'nurture':
      return 'NEW';
    case 'disqualified':
      return 'UNQUALIFIED';
  }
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

export interface HubSpotCrmOptions {
  accessToken: string;
  baseUrl?: string;
  enableCustomProperties?: boolean;
  timeoutMs?: number;
  fetchFn?: typeof fetch;
}

/**
 * HubSpot CRM v3 Contact upsert via `POST /crm/v3/objects/contacts/batch/upsert` (`idProperty: "email"`),
 * with safe 409 search-and-PATCH fallback, `Retry-After` propagation, and standard HubSpot properties
 * by default (zero `400 PROPERTY_DOESNT_EXIST` surprises).
 */
export class HubSpotCrmDestination implements CrmDestination {
  private readonly accessToken: string;
  private readonly baseUrl: string;
  private readonly enableCustomProperties: boolean;
  private readonly timeoutMs: number;
  private readonly fetchFn: typeof fetch;

  constructor(optionsOrToken: string | HubSpotCrmOptions, baseUrlArg?: string) {
    if (typeof optionsOrToken === 'string') {
      this.accessToken = optionsOrToken;
      this.baseUrl = (baseUrlArg ?? 'https://api.hubapi.com').replace(/\/$/, '');
      this.enableCustomProperties = false;
      this.timeoutMs = 5000;
      this.fetchFn = fetch;
    } else {
      this.accessToken = optionsOrToken.accessToken;
      this.baseUrl = (optionsOrToken.baseUrl ?? 'https://api.hubapi.com').replace(/\/$/, '');
      this.enableCustomProperties = optionsOrToken.enableCustomProperties ?? false;
      this.timeoutMs = optionsOrToken.timeoutMs ?? 5000;
      this.fetchFn = optionsOrToken.fetchFn ?? fetch;
    }
  }

  buildContactProperties(
    lead: InboundLead,
    enrichment: CompanyEnrichment,
    qualification: LeadQualification,
  ): Record<string, string> {
    const { firstname, lastname } = splitFullName(lead.fullName);
    const properties: Record<string, string> = {
      email: lead.email,
      firstname,
      company: lead.company,
      hs_lead_status: mapTierToHubSpotLeadStatus(qualification.tier),
    };

    if (lastname) {
      properties.lastname = lastname;
    }
    if (lead.website) {
      properties.website = lead.website;
    } else if (enrichment.isCorporateDomain) {
      properties.website = `https://${enrichment.domain}`;
    }
    if (lead.role) {
      properties.jobtitle = lead.role;
    }

    if (this.enableCustomProperties) {
      properties.lead_score = String(qualification.score);
      properties.lead_tier = qualification.tier;
      properties.qualification_notes = `${qualification.reasoning} Next: ${qualification.nextAction}`;
    }

    return properties;
  }

  private headers(): Record<string, string> {
    return {
      authorization: `Bearer ${this.accessToken}`,
      'content-type': 'application/json',
    };
  }

  private async throwForHttpFailure(res: Response, context: string): Promise<never> {
    if (res.status === 429 || res.status >= 500) {
      const retryAfterMs = parseRetryAfterMs(res.headers.get('retry-after'));
      throw new TransientDeliveryError(
        `HubSpot ${context} returned HTTP ${res.status}`,
        res.status,
        retryAfterMs,
      );
    }
    const body = await res.text();
    throw new PermanentDeliveryError(
      `HubSpot ${context} rejected payload (${res.status}): ${body}`,
      res.status,
    );
  }

  private async updateExistingContactByEmail(
    email: string,
    properties: Record<string, string>,
  ): Promise<CrmUpsertResult> {
    const searchRes = await this.fetchFn(`${this.baseUrl}/crm/v3/objects/contacts/search`, {
      method: 'POST',
      headers: this.headers(),
      body: JSON.stringify({
        filterGroups: [
          {
            filters: [{ propertyName: 'email', operator: 'EQ', value: email }],
          },
        ],
        limit: 1,
      }),
      signal: AbortSignal.timeout(this.timeoutMs),
    });

    if (!searchRes.ok) {
      await this.throwForHttpFailure(searchRes, 'contact search');
    }

    const searchData = (await searchRes.json()) as { results?: Array<{ id?: string }> };
    const existingId = searchData.results?.[0]?.id;
    if (!existingId) {
      throw new TransientDeliveryError(
        'HubSpot returned 409 Conflict but contact search could not locate existing ID',
        409,
      );
    }

    const patchRes = await this.fetchFn(
      `${this.baseUrl}/crm/v3/objects/contacts/${encodeURIComponent(existingId)}`,
      {
        method: 'PATCH',
        headers: this.headers(),
        body: JSON.stringify({ properties }),
        signal: AbortSignal.timeout(this.timeoutMs),
      },
    );

    if (!patchRes.ok) {
      await this.throwForHttpFailure(patchRes, 'contact patch');
    }

    const patchData = (await patchRes.json()) as { id?: string };
    const recordId = patchData.id?.trim() || existingId;
    return { recordId, action: 'updated' };
  }

  async upsertLead(
    lead: InboundLead,
    enrichment: CompanyEnrichment,
    qualification: LeadQualification,
  ): Promise<CrmUpsertResult> {
    const properties = this.buildContactProperties(lead, enrichment, qualification);

    const res = await this.fetchFn(`${this.baseUrl}/crm/v3/objects/contacts/batch/upsert`, {
      method: 'POST',
      headers: this.headers(),
      body: JSON.stringify({
        inputs: [
          {
            idProperty: 'email',
            id: lead.email,
            properties,
          },
        ],
      }),
      signal: AbortSignal.timeout(this.timeoutMs),
    });

    if (res.status === 409) {
      return this.updateExistingContactByEmail(lead.email, properties);
    }

    if (!res.ok) {
      await this.throwForHttpFailure(res, 'batch upsert');
    }

    const data = (await res.json()) as {
      results?: Array<{ id?: string; new?: boolean }>;
    };
    const first = data.results?.[0];
    const recordId = first?.id?.trim();

    if (!recordId) {
      throw new TransientDeliveryError(
        'HubSpot batch upsert succeeded without returning a contact record ID',
        res.status,
      );
    }

    return {
      recordId,
      action: first?.new === false ? 'updated' : 'created',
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
  private readonly fetchFn: typeof fetch;
  private readonly timeoutMs: number;

  constructor(
    private readonly webhookUrl: string,
    options: { fetchFn?: typeof fetch; timeoutMs?: number } = {},
  ) {
    this.fetchFn = options.fetchFn ?? fetch;
    this.timeoutMs = options.timeoutMs ?? 4000;
  }

  formatHotLeadMessage(
    lead: InboundLead,
    qualification: LeadQualification,
    crmRecordId: string,
  ): string {
    const safeName = escapeSlackMrkdwn(lead.fullName);
    const safeCompany = escapeSlackMrkdwn(lead.company);
    const safeEmail = escapeSlackMrkdwn(lead.email);
    const safeOwner = escapeSlackMrkdwn(qualification.recommendedOwner);
    const safeCrmId = escapeSlackMrkdwn(crmRecordId);
    const safeSignals = qualification.intentSignals.map(escapeSlackMrkdwn).join('; ');
    const safeNext = escapeSlackMrkdwn(qualification.nextAction);

    return [
      `*Hot Lead (${qualification.score}/100)* — ${safeName} @ ${safeCompany}`,
      `Email: ${safeEmail} | Owner: ${safeOwner} | CRM ID: ${safeCrmId}`,
      `Signals: ${safeSignals}`,
      `Next: ${safeNext}`,
    ].join('\n');
  }

  async notifyHotLead(
    lead: InboundLead,
    qualification: LeadQualification,
    crmRecordId: string,
  ): Promise<boolean> {
    const text = this.formatHotLeadMessage(lead, qualification, crmRecordId);

    const res = await this.fetchFn(this.webhookUrl, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ text }),
      signal: AbortSignal.timeout(this.timeoutMs),
    });

    if (res.status === 429 || res.status >= 500) {
      const retryAfterMs = parseRetryAfterMs(res.headers.get('retry-after'));
      throw new TransientDeliveryError(
        `Slack webhook returned HTTP ${res.status}`,
        res.status,
        retryAfterMs,
      );
    }
    if (!res.ok) {
      throw new PermanentDeliveryError(`Slack webhook rejected payload (${res.status})`, res.status);
    }
    return true;
  }
}
