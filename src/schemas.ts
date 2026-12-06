import { z } from 'zod';

export const LeadTierSchema = z.enum(['hot', 'warm', 'nurture', 'disqualified']);
export type LeadTier = z.infer<typeof LeadTierSchema>;

export const ScoredBySchema = z.enum(['gemini', 'deterministic', 'deterministic_fallback']);
export type ScoredBy = z.infer<typeof ScoredBySchema>;

export const SlackStatusSchema = z.enum(['sent', 'failed', 'skipped']);
export type SlackStatus = z.infer<typeof SlackStatusSchema>;

export const CrmActionSchema = z.enum(['created', 'updated', 'none']);
export type CrmAction = z.infer<typeof CrmActionSchema>;

const HttpUrlSchema = z
  .string()
  .trim()
  .url('website must be a valid URL')
  .refine((value) => {
    try {
      const protocol = new URL(value).protocol;
      return protocol === 'https:' || protocol === 'http:';
    } catch {
      return false;
    }
  }, 'website must use http:// or https://');

export const InboundLeadSchema = z.object({
  fullName: z.string().trim().min(2, 'fullName must be at least 2 characters').max(120),
  email: z
    .string()
    .trim()
    .email('email must be a valid email address')
    .transform((v) => v.toLowerCase()),
  company: z.string().trim().min(1, 'company is required').max(160),
  website: HttpUrlSchema.optional(),
  role: z.string().trim().min(1).max(120).optional(),
  employeesCount: z.number().int().positive().max(1_000_000).optional(),
  monthlyLeadVolume: z.number().int().nonnegative().max(10_000_000).optional(),
  budgetUsd: z.number().nonnegative().max(100_000_000).optional(),
  message: z.string().trim().min(5, 'message must describe what the lead needs').max(4000),
  source: z
    .enum(['website_form', 'linkedin_inbound', 'partner_referral', 'email_inbox'])
    .default('website_form'),
  submittedAt: z.string().datetime().optional(),
  idempotencyKey: z
    .string()
    .trim()
    .min(8, 'idempotencyKey must be at least 8 characters')
    .max(128, 'idempotencyKey must be at most 128 characters')
    .regex(/^[A-Za-z0-9._:@/-]+$/, 'idempotencyKey contains unsupported characters')
    .optional(),
});

export type InboundLead = z.infer<typeof InboundLeadSchema>;

export const CompanyEnrichmentSchema = z.object({
  domain: z.string(),
  isCorporateDomain: z.boolean(),
  estimatedIndustry: z.string(),
  estimatedHeadcountBand: z.enum(['1-10', '11-50', '51-200', '201-1000', '1000+']),
  signals: z.array(z.string()),
  enrichedVia: z.enum(['heuristic', 'http_enrichment_api']),
});

export type CompanyEnrichment = z.infer<typeof CompanyEnrichmentSchema>;

export const LeadQualificationSchema = z.object({
  score: z.number().int().min(0).max(100),
  tier: LeadTierSchema,
  intentSignals: z.array(z.string().min(1)).min(1).max(8),
  recommendedOwner: z.enum([
    'enterprise_ae',
    'smb_ae',
    'automation_specialist',
    'self_serve_nurture',
  ]),
  nextAction: z.string().min(5).max(300),
  reasoning: z.string().min(10).max(600),
  confidence: z.number().min(0).max(1),
});

export type LeadQualification = z.infer<typeof LeadQualificationSchema>;

export const ProcessedLeadResultSchema = z.object({
  status: z.enum(['processed', 'duplicate', 'dlq_queued']),
  idempotencyKey: z.string(),
  duplicate: z.boolean(),
  lead: InboundLeadSchema,
  enrichment: CompanyEnrichmentSchema,
  qualification: LeadQualificationSchema,
  scoredBy: ScoredBySchema,
  fallbackReason: z.string().optional(),
  crmRecordId: z.string().nullable(),
  crmAction: CrmActionSchema,
  slackNotified: z.boolean(),
  slackStatus: SlackStatusSchema,
  slackWarning: z.string().optional(),
  attempts: z.number().int().nonnegative(),
  dlqEntryId: z.string().nullable(),
  processedAt: z.string().datetime(),
});

export type ProcessedLeadResult = z.infer<typeof ProcessedLeadResultSchema>;
