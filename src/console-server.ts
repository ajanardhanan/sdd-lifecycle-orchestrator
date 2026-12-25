import { createServer, request as httpRequest, type IncomingMessage, type ServerResponse } from 'node:http';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { Client, Connection } from '@temporalio/client';
import {
  EpicLifecycleWorkflow,
  epicIntakeSignal,
  getLifecycleStatusQuery,
  prClosedSignal,
  prDecisionSignal,
  qaSignOffSignal,
  rfcDecisionSignal,
  specDecisionSignal,
} from './workflows';
import type { EpicIntakeInput, EpicLifecycleState } from './types';

const TASK_QUEUE = 'sdd-lifecycle';
const TEMPORAL_ADDRESS = process.env.TEMPORAL_ADDRESS ?? '127.0.0.1:7233';
const TEMPORAL_UI_INTERNAL_PORT = Number(process.env.TEMPORAL_UI_INTERNAL_PORT ?? 8233);
const TEMPORAL_UI_URL = (process.env.TEMPORAL_UI_URL ?? 'http://localhost:8233').replace(/\/+$/, '');
const CONSOLE_PORT = Number(process.env.PORT ?? process.env.SDD_CONSOLE_PORT ?? 8090);
const HTML_PATH = resolve(__dirname, '../public/index.html');

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((res, rej) => {
    const chunks: Buffer[] = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => res(Buffer.concat(chunks).toString('utf8')));
    req.on('error', rej);
  });
}

function sendJson(res: ServerResponse, status: number, body: unknown) {
  res.writeHead(status, {
    'Content-Type': 'application/json',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type',
  });
  res.end(JSON.stringify(body, null, 2));
}

function proxyTemporalUi(req: IncomingMessage, res: ServerResponse) {
  const upstreamReq = httpRequest(
    {
      hostname: '127.0.0.1',
      port: TEMPORAL_UI_INTERNAL_PORT,
      path: req.url ?? '/temporal-ui/',
      method: req.method ?? 'GET',
      headers: {
        ...req.headers,
        host: `127.0.0.1:${TEMPORAL_UI_INTERNAL_PORT}`,
      },
    },
    (upstreamRes) => {
      res.writeHead(upstreamRes.statusCode ?? 502, upstreamRes.headers);
      upstreamRes.pipe(res);
    }
  );

  upstreamReq.on('error', (err) => {
    res.writeHead(502, { 'Content-Type': 'text/plain' });
    res.end(`Temporal Web UI upstream unavailable: ${err.message}`);
  });

  req.pipe(upstreamReq);
}

async function connectTemporalWithRetry(address: string, retries = 30): Promise<Connection> {
  let lastErr: unknown;
  for (let i = 0; i < retries; i++) {
    try {
      return await Connection.connect({ address });
    } catch (err) {
      lastErr = err;
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
  throw lastErr;
}

async function main() {
  const connection = await connectTemporalWithRetry(TEMPORAL_ADDRESS);
  const client = new Client({ connection, namespace: 'default' });

  const server = createServer(async (req, res) => {
    const rawUrl = req.url ?? '/';
    const url = new URL(rawUrl, `http://localhost:${CONSOLE_PORT}`);
    const path = url.pathname;

    // Reverse proxy official Temporal Web UI under /temporal-ui (for single-port Cloud Run hosting)
    if (path === '/temporal-ui') {
      res.writeHead(302, { Location: '/temporal-ui/' });
      res.end();
      return;
    }
    if (path.startsWith('/temporal-ui/')) {
      proxyTemporalUi(req, res);
      return;
    }

    if (req.method === 'OPTIONS') {
      res.writeHead(204, {
        'Access-Control-Allow-Origin': '*',
        'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
        'Access-Control-Allow-Headers': 'Content-Type',
      });
      res.end();
      return;
    }

    try {
      if (req.method === 'GET' && (path === '/' || path === '/index.html')) {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(readFileSync(HTML_PATH, 'utf8'));
        return;
      }

      if (req.method === 'GET' && path === '/api/health') {
        return sendJson(res, 200, {
          status: 'ok',
          temporalAddress: TEMPORAL_ADDRESS,
          temporalUiUrl: TEMPORAL_UI_URL,
          taskQueue: TASK_QUEUE,
        });
      }

      // List all EpicLifecycleWorkflow executions straight from Temporal Server
      if (req.method === 'GET' && path === '/api/epics') {
        const items: Array<{
          workflowId: string;
          runId: string;
          temporalStatus: string;
          temporalUiLink: string;
          state?: EpicLifecycleState;
        }> = [];

        for await (const wf of client.workflow.list({
          query: `WorkflowType = "EpicLifecycleWorkflow"`,
        })) {
          let state: EpicLifecycleState | undefined;
          try {
            const handle = client.workflow.getHandle(wf.workflowId, wf.runId);
            state = await handle.query(getLifecycleStatusQuery);
          } catch {
            // Fall back cleanly if query unavailable
          }
          items.push({
            workflowId: wf.workflowId,
            runId: wf.runId,
            temporalStatus: wf.status.name,
            temporalUiLink: `${TEMPORAL_UI_URL}/namespaces/default/workflows/${encodeURIComponent(wf.workflowId)}/${encodeURIComponent(wf.runId)}/history`,
            state,
          });
        }
        return sendJson(res, 200, {
          temporalUiUrl: TEMPORAL_UI_URL,
          drydockUrl: process.env.DRYDOCK_URL || null,
          epics: items,
        });
      }

      // Start EpicLifecycleWorkflow via idempotent signalWithStart (Phase A)
      if (req.method === 'POST' && path === '/api/epics') {
        const body = JSON.parse((await readBody(req)) || '{}') as EpicIntakeInput;
        const epicKey = (body.epicKey || `LIB-${Math.floor(200 + Math.random() * 799)}`).toUpperCase();
        const workflowId = `epic-${epicKey}`;
        const input: EpicIntakeInput = {
          epicKey,
          title: body.title || 'Damaged Book Return Fine & Automatic Quarantine Notification',
          goal: body.goal || 'Assess damaged-book penalty on loan return, quarantine the book copy, and alert library ops & member with zero baseline impact.',
          owner: body.owner || 'anil@platform.dev',
          team: body.team || 'Book Library Platform',
          agent: body.agent === 'Claude Code' ? 'Claude Code' : 'AWS Kiro',
          repos: Array.isArray(body.repos) && body.repos.length > 0 ? body.repos : undefined,
          epicFileName: body.epicFileName ? String(body.epicFileName) : undefined,
          epicDocument: body.epicDocument ? String(body.epicDocument).slice(0, 120_000) : undefined,
          githubOrg: body.githubOrg ? String(body.githubOrg).trim() : (process.env.GITHUB_ORG ?? 'ajanardhanan'),
          pushToGitHub: Boolean(body.pushToGitHub),
          hasSchemaMigration: Boolean(body.hasSchemaMigration),
          simulateBuildFailureOnce: Boolean(body.simulateBuildFailureOnce),
          simulateTestFailureOnce: Boolean(body.simulateTestFailureOnce),
          autoApproveGates: Boolean(body.autoApproveGates),
        };

        const handle = await client.workflow.signalWithStart(EpicLifecycleWorkflow, {
          workflowId,
          taskQueue: TASK_QUEUE,
          args: [input],
          signal: epicIntakeSignal,
          signalArgs: [input],
        });

        return sendJson(res, 201, {
          workflowId: handle.workflowId,
          runId: handle.signaledRunId,
          temporalUiLink: `${TEMPORAL_UI_URL}/namespaces/default/workflows/${encodeURIComponent(handle.workflowId)}`,
        });
      }

      // Get live state + Temporal Event History tail for one epic
      const detailMatch = path.match(/^\/api\/epics\/([^/]+)$/);
      if (detailMatch && req.method === 'GET') {
        const workflowId = decodeURIComponent(detailMatch[1]);
        const runIdParam = url.searchParams.get('runId') || undefined;
        const handle = client.workflow.getHandle(workflowId, runIdParam);
        const desc = await handle.describe();
        const state = await handle.query(getLifecycleStatusQuery);
        const hist = await handle.fetchHistory();
        const recentEvents = (hist.events ?? []).slice(-25).map((ev) => ({
          eventId: Number(ev.eventId ?? 0),
          eventType: String(ev.eventType ?? ''),
          eventTime: ev.eventTime?.seconds ? new Date(Number(ev.eventTime.seconds) * 1000).toISOString() : undefined,
        }));

        return sendJson(res, 200, {
          workflowId,
          runId: desc.runId,
          temporalStatus: desc.status.name,
          historyLength: desc.historyLength,
          temporalUiLink: `${TEMPORAL_UI_URL}/namespaces/default/workflows/${encodeURIComponent(workflowId)}/${encodeURIComponent(desc.runId)}/history`,
          temporalUiUrl: TEMPORAL_UI_URL,
          state,
          recentEvents,
        });
      }

      // Send Human-in-the-Loop Gate Signals (G1, G2, G3, G4, PR_CLOSE)
      const signalMatch = path.match(/^\/api\/epics\/([^/]+)\/signal\/([^/]+)$/);
      if (signalMatch && req.method === 'POST') {
        const workflowId = decodeURIComponent(signalMatch[1]);
        const signalName = decodeURIComponent(signalMatch[2]);
        const body = JSON.parse((await readBody(req)) || '{}');
        const handle = client.workflow.getHandle(workflowId);

        switch (signalName) {
          case 'rfcDecision':
            await handle.signal(rfcDecisionSignal, {
              approved: Boolean(body.approved),
              reviewer: String(body.reviewer || 'chief-architect@platform.dev'),
              feedback: body.feedback ? String(body.feedback) : undefined,
              confirmedRepos: Array.isArray(body.confirmedRepos) ? body.confirmedRepos.map(String) : undefined,
            });
            break;
          case 'specDecision':
            await handle.signal(specDecisionSignal, {
              repo: String(body.repo),
              approved: Boolean(body.approved),
              reviewer: String(body.reviewer || `codeowner-${body.repo}@platform.dev`),
              feedback: body.feedback ? String(body.feedback) : undefined,
            });
            break;
          case 'qaSignOff':
            await handle.signal(qaSignOffSignal, {
              approved: Boolean(body.approved),
              reviewer: String(body.reviewer || 'qa-lead@platform.dev'),
              feedback: body.feedback ? String(body.feedback) : undefined,
            });
            break;
          case 'prDecision':
            await handle.signal(prDecisionSignal, {
              repo: String(body.repo),
              approved: Boolean(body.approved),
              reviewer: String(body.reviewer || `codeowner-${body.repo}@platform.dev`),
              feedback: body.feedback ? String(body.feedback) : undefined,
            });
            break;
          case 'prClosed':
            await handle.signal(prClosedSignal, {
              repo: String(body.repo),
              merged: Boolean(body.merged),
              closedBy: String(body.closedBy || 'github-webhook'),
            });
            break;
          default:
            return sendJson(res, 400, { error: `Unknown signal: ${signalName}` });
        }

        return sendJson(res, 200, { ok: true, workflowId, signal: signalName });
      }

      return sendJson(res, 404, { error: `Not found: ${req.method} ${path}` });
    } catch (err) {
      return sendJson(res, 500, { error: String(err instanceof Error ? err.message : err) });
    }
  });

  server.listen(CONSOLE_PORT, '0.0.0.0', () => {
    console.log(`[SDD Traceability Console] Running at http://0.0.0.0:${CONSOLE_PORT}`);
    console.log(`[Temporal Web UI]          External URL: ${TEMPORAL_UI_URL}`);
  });
}

main().catch((err) => {
  console.error('[SDD Traceability Console] Fatal error:', err);
  process.exit(1);
});
