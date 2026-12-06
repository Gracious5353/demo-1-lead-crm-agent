import { readFileSync } from 'node:fs';
import path from 'node:path';
import { describe, expect, it } from 'vitest';

interface N8nNode {
  id: string;
  name: string;
  type: string;
  typeVersion: number;
  onError?: string;
  credentials?: Record<string, unknown>;
  parameters: Record<string, unknown>;
}

interface N8nWorkflow {
  name: string;
  nodes: N8nNode[];
  connections: Record<string, { main?: Array<Array<{ node: string; type: string; index: number }>> }>;
}

describe('n8n workflow.json Structural & Runtime Safety Validation', () => {
  const raw = readFileSync(path.resolve(import.meta.dirname, '../workflow.json'), 'utf8');
  const workflow = JSON.parse(raw) as N8nWorkflow;
  const nodeByName = new Map(workflow.nodes.map((n) => [n.name, n]));

  it('contains zero hardcoded secrets and zero fragile $env.* secret references', () => {
    expect(workflow.name).toBeTruthy();
    expect(workflow.nodes.length).toBeGreaterThanOrEqual(8);
    expect(raw).not.toMatch(/sk-[A-Za-z0-9]{20,}|AIza[0-9A-Za-z-_]{30,}|xoxb-|pat-[a-z0-9-]+/i);
    expect(raw).not.toContain('$env.');
  });

  it('prevents the undefined_ idempotency key fabrication bug in the normalize node', () => {
    const normalizeNode = workflow.nodes.find((n) => n.type === 'n8n-nodes-base.set');
    expect(normalizeNode).toBeDefined();
    const serialized = JSON.stringify(normalizeNode!.parameters);
    expect(serialized).not.toContain("$json.body.email + '_'");
    expect(serialized).not.toContain('toISODate');
  });

  it('configures the worker HTTP Request node with neverError, fullResponse, Header Auth credential, and x-notification-mode: n8n', () => {
    const workerNode = nodeByName.get('Enrich, Score & Sync Worker');
    expect(workerNode).toBeDefined();
    expect(workerNode!.type).toBe('n8n-nodes-base.httpRequest');
    expect(workerNode!.onError).toBe('continueRegularOutput');
    expect(workerNode!.credentials?.httpHeaderAuth).toBeDefined();

    const params = workerNode!.parameters;
    expect(params.authentication).toBe('genericCredentialType');
    expect(params.genericAuthType).toBe('httpHeaderAuth');
    expect(String(params.jsonHeaders)).toContain('x-notification-mode');
    expect(String(params.jsonHeaders)).toContain('n8n');

    const responseOpts = (
      params.options as { response?: { response?: { fullResponse?: boolean; neverError?: boolean } } }
    )?.response?.response;
    expect(responseOpts?.fullResponse).toBe(true);
    expect(responseOpts?.neverError).toBe(true);
  });

  it('configures Switch v3.2 and If v2.2 with version:2, unique condition IDs, and fallback routed to Respond to Webhook', () => {
    const switchNode = nodeByName.get('Route Processing Outcome');
    expect(switchNode).toBeDefined();
    expect(switchNode!.typeVersion).toBe(3.2);

    const switchParams = switchNode!.parameters as {
      rules: {
        values: Array<{
          outputKey: string;
          conditions: {
            options: { version?: number };
            conditions: Array<{ id?: string }>;
          };
        }>;
      };
      options: { fallbackOutput?: string };
    };
    expect(switchParams.options.fallbackOutput).toBe('extra');

    const conditionIds = new Set<string>();
    for (const rule of switchParams.rules.values) {
      expect(rule.conditions.options.version).toBe(2);
      for (const cond of rule.conditions.conditions) {
        expect(cond.id).toBeTruthy();
        expect(conditionIds.has(cond.id!)).toBe(false);
        conditionIds.add(cond.id!);
      }
    }

    // Verify 4th Switch output (fallback for 400/401/409/429/500) wires directly to Respond to Webhook
    const switchOutputs = workflow.connections['Route Processing Outcome']?.main ?? [];
    expect(switchOutputs).toHaveLength(4);
    expect(switchOutputs[3]?.[0]?.node).toBe('Respond to Webhook');

    const ifNode = nodeByName.get('Is Hot Lead?');
    expect(ifNode).toBeDefined();
    expect(ifNode!.typeVersion).toBe(2.2);
    const ifConditions = (
      ifNode!.parameters as {
        conditions: { options: { version?: number }; conditions: Array<{ id?: string }> };
      }
    ).conditions;
    expect(ifConditions.options.version).toBe(2);
    expect(ifConditions.conditions[0]?.id).toBeTruthy();
  });

  it('prevents Slack API response leakage and guards Slack nodes with continueRegularOutput', () => {
    const slackHot = nodeByName.get('Slack Hot Lead Alert');
    const slackDlq = nodeByName.get('Slack DLQ Ops Alert');
    expect(slackHot?.onError).toBe('continueRegularOutput');
    expect(slackDlq?.onError).toBe('continueRegularOutput');

    const respondNode = nodeByName.get('Respond to Webhook');
    expect(respondNode).toBeDefined();
    const bodyExpr = String(respondNode!.parameters.responseBody);
    const statusExpr = String(
      (respondNode!.parameters.options as { responseCode?: string })?.responseCode ?? '',
    );

    expect(bodyExpr).toContain("$('Enrich, Score & Sync Worker').item.json.body");
    expect(bodyExpr).toContain('Lead worker unavailable');
    expect(statusExpr).toContain("$('Enrich, Score & Sync Worker').item.json.statusCode || 502");
  });
});
