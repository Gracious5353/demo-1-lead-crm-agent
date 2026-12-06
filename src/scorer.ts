import { GoogleGenAI } from '@google/genai';
import { z } from 'zod';
import {
  type CompanyEnrichment,
  type InboundLead,
  type LeadQualification,
  LeadQualificationSchema,
} from './schemas.js';

export interface LeadScorer {
  score(lead: InboundLead, enrichment: CompanyEnrichment): Promise<LeadQualification>;
}

/**
 * Deterministic scoring engine for offline tests, local staging, and rate-limit fallback.
 */
export class DeterministicRuleScorer implements LeadScorer {
  async score(lead: InboundLead, enrichment: CompanyEnrichment): Promise<LeadQualification> {
    let score = 35;
    const intentSignals: string[] = [];

    if (enrichment.isCorporateDomain) {
      score += 15;
      intentSignals.push(`Verified corporate domain (${enrichment.domain})`);
    } else {
      score -= 10;
      intentSignals.push('Personal email address used');
    }

    if (lead.employeesCount && lead.employeesCount >= 50) {
      score += 15;
      intentSignals.push(`Team size >= 50 (${lead.employeesCount})`);
    } else if (lead.employeesCount && lead.employeesCount >= 11) {
      score += 10;
      intentSignals.push(`Growing SMB team (${lead.employeesCount})`);
    }

    if (lead.budgetUsd && lead.budgetUsd >= 5000) {
      score += 20;
      intentSignals.push(`High project budget ($${lead.budgetUsd.toLocaleString()})`);
    } else if (lead.budgetUsd && lead.budgetUsd >= 1000) {
      score += 12;
      intentSignals.push(`Qualified project budget ($${lead.budgetUsd.toLocaleString()})`);
    }

    if (/n8n|hubspot|crm|mcp|agent|webhook|automation|invoice|erp/i.test(lead.message)) {
      score += 12;
      intentSignals.push('Specific workflow/integration scope stated');
    }

    if (/urgent|asap|this week|48h|immediately|deadline|manual/i.test(lead.message)) {
      score += 10;
      intentSignals.push('Immediate timeline urgency detected');
    }

    if (/student|homework|free template|just browsing|spam/i.test(lead.message)) {
      score = Math.min(score, 20);
      intentSignals.push('Non-commercial or low-intent signal');
    }

    const boundedScore = Math.max(0, Math.min(100, score));
    const tier: LeadQualification['tier'] =
      boundedScore >= 75
        ? 'hot'
        : boundedScore >= 50
          ? 'warm'
          : boundedScore >= 30
            ? 'nurture'
            : 'disqualified';

    const recommendedOwner: LeadQualification['recommendedOwner'] =
      tier === 'hot' && (lead.employeesCount ?? 0) >= 100
        ? 'enterprise_ae'
        : tier === 'hot'
          ? 'automation_specialist'
          : tier === 'warm'
            ? 'smb_ae'
            : 'self_serve_nurture';

    const nextAction =
      tier === 'hot'
        ? 'Route to Slack #hot-leads and send 48-hour staging prototype invite'
        : tier === 'warm'
          ? 'Send discovery spec template and schedule 15-minute scope check'
          : tier === 'nurture'
            ? 'Enroll in workflow case-study sequence'
            : 'Archive in CRM without AE notification';

    return LeadQualificationSchema.parse({
      score: boundedScore,
      tier,
      intentSignals: intentSignals.length > 0 ? intentSignals : ['Baseline inbound submission'],
      recommendedOwner,
      nextAction,
      reasoning: `Scored ${boundedScore}/100 (${tier}) for ${lead.company} (${enrichment.estimatedIndustry}) based on domain, team size, budget, and integration intent.`,
      confidence: 0.91,
    });
  }
}

/**
 * Gemini structured-output lead qualifier with schema enforcement and safe fallback.
 */
export class GeminiLeadScorer implements LeadScorer {
  private readonly ai: GoogleGenAI;
  private readonly fallback = new DeterministicRuleScorer();

  constructor(
    apiKey: string,
    private readonly model: string = 'gemini-4-hydrogen',
  ) {
    this.ai = new GoogleGenAI({ apiKey });
  }

  async score(lead: InboundLead, enrichment: CompanyEnrichment): Promise<LeadQualification> {
    const jsonSchema = z.toJSONSchema(LeadQualificationSchema) as Record<string, unknown>;
    const prompt = [
      'Qualify this B2B automation lead into strict JSON matching the schema.',
      `Lead: ${JSON.stringify(lead)}`,
      `Enrichment: ${JSON.stringify(enrichment)}`,
    ].join('\n');

    try {
      const response = await this.ai.models.generateContent({
        model: this.model,
        contents: prompt,
        config: {
          responseMimeType: 'application/json',
          responseJsonSchema: jsonSchema,
        },
      });
      const rawText = response.text;
      if (!rawText) {
        return this.fallback.score(lead, enrichment);
      }
      const parsed = LeadQualificationSchema.safeParse(JSON.parse(rawText));
      return parsed.success ? parsed.data : this.fallback.score(lead, enrichment);
    } catch {
      return this.fallback.score(lead, enrichment);
    }
  }
}
