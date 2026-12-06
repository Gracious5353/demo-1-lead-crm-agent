import { loadEnvFileIfPresent, loadRuntimeConfig } from '../src/env.js';

interface HubSpotPropertyDefinition {
  name: string;
  label: string;
  type: 'string' | 'number' | 'enumeration';
  fieldType: 'text' | 'textarea' | 'number' | 'select';
  groupName: string;
  description: string;
  options?: Array<{ label: string; value: string; displayOrder: number }>;
}

const CUSTOM_CONTACT_PROPERTIES: HubSpotPropertyDefinition[] = [
  {
    name: 'lead_score',
    label: 'AI Lead Score',
    type: 'number',
    fieldType: 'number',
    groupName: 'contactinformation',
    description: '0-100 commercial fit score assigned by the AI Lead Qualification worker.',
  },
  {
    name: 'lead_tier',
    label: 'AI Lead Tier',
    type: 'enumeration',
    fieldType: 'select',
    groupName: 'contactinformation',
    description: 'Qualification routing tier assigned by the AI Lead Qualification worker.',
    options: [
      { label: 'Hot', value: 'hot', displayOrder: 1 },
      { label: 'Warm', value: 'warm', displayOrder: 2 },
      { label: 'Nurture', value: 'nurture', displayOrder: 3 },
      { label: 'Disqualified', value: 'disqualified', displayOrder: 4 },
    ],
  },
  {
    name: 'qualification_notes',
    label: 'AI Qualification Notes',
    type: 'string',
    fieldType: 'textarea',
    groupName: 'contactinformation',
    description: 'Structured reasoning and recommended next action from the AI qualification worker.',
  },
];

async function main(): Promise<void> {
  loadEnvFileIfPresent();
  const cfg = loadRuntimeConfig();

  if (!cfg.hubspotAccessToken) {
    console.error('Error: HUBSPOT_ACCESS_TOKEN is required to provision custom HubSpot properties.');
    process.exit(1);
  }

  for (const prop of CUSTOM_CONTACT_PROPERTIES) {
    const res = await fetch(`${cfg.hubspotBaseUrl.replace(/\/$/, '')}/crm/v3/properties/contacts`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${cfg.hubspotAccessToken}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify(prop),
      signal: AbortSignal.timeout(8000),
    });

    if (res.status === 409) {
      console.log(`[skip] Property "${prop.name}" already exists in HubSpot.`);
      continue;
    }
    if (!res.ok) {
      const body = await res.text();
      throw new Error(`Failed creating property "${prop.name}" (${res.status}): ${body}`);
    }
    console.log(`[created] Property "${prop.name}" provisioned in HubSpot.`);
  }

  console.log('\nDone. You can now set HUBSPOT_ENABLE_CUSTOM_PROPERTIES=true in .env.');
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exit(1);
});
