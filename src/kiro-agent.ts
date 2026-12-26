/**
 * AWS Kiro Agent Adapter for Spec-Driven Lifecycle Orchestrator.
 *
 * Execution backend priority (transparently reported in every Phase Artifact):
 *   1. Local AWS Kiro CLI (`kiro-cli`) when installed & KIRO_CLI_ENABLED=true
 *   2. Amazon Bedrock Converse API (`@aws-sdk/client-bedrock-runtime`) when AWS credentials are configured
 *   3. Google Vertex AI Gemini (native Cloud Run ADC metadata token or VERTEX_ACCESS_TOKEN) when running on GCP
 *   4. Deterministic Epic-Aware Spec & Code Synthesizer (parses the uploaded epic document directly)
 */
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { BedrockRuntimeClient, ConverseCommand } from '@aws-sdk/client-bedrock-runtime';

const execFileAsync = promisify(execFile);

export interface AgentExecutionResult {
  backend: 'aws-kiro-cli' | 'aws-bedrock' | 'gcp-vertex-ai' | 'epic-aware-synthesizer';
  model: string;
  text: string;
}

const BEDROCK_REGION = process.env.AWS_REGION ?? 'us-east-1';
const BEDROCK_MODEL = process.env.BEDROCK_MODEL_ID ?? 'us.amazon.nova-pro-v1:0';
const BEDROCK_FALLBACK_MODELS = [BEDROCK_MODEL, 'us.amazon.nova-pro-v1:0', 'us.anthropic.claude-sonnet-4-6'].filter(
  (v, i, arr) => Boolean(v) && arr.indexOf(v) === i
);
const GCP_PROJECT = process.env.GOOGLE_CLOUD_PROJECT ?? process.env.GCP_PROJECT ?? 'aihealthcare-449603';
const VERTEX_LOCATION = process.env.VERTEX_LOCATION ?? 'us-central1';
const VERTEX_MODEL = process.env.VERTEX_MODEL_ID ?? 'gemini-2.5-flash';

async function tryKiroCli(prompt: string): Promise<AgentExecutionResult | null> {
  if (process.env.KIRO_CLI_ENABLED !== 'true') return null;
  try {
    const { stdout } = await execFileAsync('kiro-cli', ['chat', '--no-interactive', prompt], {
      timeout: 45_000,
      maxBuffer: 4 * 1024 * 1024,
    });
    if (stdout && stdout.trim().length > 20) {
      return { backend: 'aws-kiro-cli', model: 'kiro-cli', text: stdout.trim() };
    }
  } catch {
    // Fall through to next backend
  }
  return null;
}

async function tryAwsBedrock(systemPrompt: string, userPrompt: string, maxTokens = 3200): Promise<AgentExecutionResult | null> {
  if (!process.env.AWS_ACCESS_KEY_ID && !process.env.AWS_PROFILE && !process.env.AWS_WEB_IDENTITY_TOKEN_FILE) {
    return null;
  }
  const client = new BedrockRuntimeClient({ region: BEDROCK_REGION });
  for (const modelId of BEDROCK_FALLBACK_MODELS) {
    try {
      const resp = await client.send(
        new ConverseCommand({
          modelId,
          system: [{ text: systemPrompt }],
          messages: [{ role: 'user', content: [{ text: userPrompt }] }],
          inferenceConfig: { maxTokens, temperature: 0.2 },
        })
      );
      const text = resp.output?.message?.content?.map((c) => ('text' in c ? c.text : '')).join('\n').trim();
      if (text) {
        return { backend: 'aws-bedrock', model: modelId, text };
      }
    } catch (err) {
      console.warn(`[kiro-agent] Bedrock (${modelId}) failed:`, err instanceof Error ? err.message : String(err));
    }
  }
  return null;
}

async function getGcpMetadataToken(): Promise<string | null> {
  if (process.env.VERTEX_ACCESS_TOKEN) return process.env.VERTEX_ACCESS_TOKEN;
  try {
    const res = await fetch(
      'http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token',
      { headers: { 'Metadata-Flavor': 'Google' }, signal: AbortSignal.timeout(1200) }
    );
    if (res.ok) {
      const json = (await res.json()) as { access_token?: string };
      return json.access_token ?? null;
    }
  } catch {
    // Not on GCE/Cloud Run
  }
  return null;
}

async function tryVertexAi(systemPrompt: string, userPrompt: string): Promise<AgentExecutionResult | null> {
  const token = await getGcpMetadataToken();
  if (!token) return null;
  try {
    const url = `https://${VERTEX_LOCATION}-aiplatform.googleapis.com/v1/projects/${GCP_PROJECT}/locations/${VERTEX_LOCATION}/publishers/google/models/${VERTEX_MODEL}:generateContent`;
    const res = await fetch(url, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        systemInstruction: { parts: [{ text: systemPrompt }] },
        contents: [{ role: 'user', parts: [{ text: userPrompt }] }],
        generationConfig: { temperature: 0.2, maxOutputTokens: 1800 },
      }),
      signal: AbortSignal.timeout(30_000),
    });
    if (res.ok) {
      const json = (await res.json()) as any;
      const text = json?.candidates?.[0]?.content?.parts?.map((p: any) => p.text || '').join('\n').trim();
      if (text) {
        return { backend: 'gcp-vertex-ai', model: VERTEX_MODEL, text };
      }
    }
  } catch {
    // Fall through to deterministic synthesizer
  }
  return null;
}

/**
 * Extracts concrete requirements/bullets from an uploaded epic document so even
 * offline synthesis produces genuinely tailored RFCs, EARS specs, code, and tests.
 */
export function extractEpicHighlights(epicDocument?: string): string[] {
  if (!epicDocument || !epicDocument.trim()) return [];
  const lines = epicDocument
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter((l) => l.length > 10 && !l.startsWith('#') && !l.startsWith('```'));
  const bullets = lines
    .filter((l) => /^[-*•\d.]/.test(l) || /shall|must|when|if|goal|scope|requirement|acceptance/i.test(l))
    .map((l) => l.replace(/^[-*•\d.)\s]+/, '').trim())
    .filter(Boolean);
  return (bullets.length > 0 ? bullets : lines).slice(0, 6);
}

/**
 * Runs an AWS Kiro spec/code task across the configured real AI backend chain,
 * falling back cleanly to epic-aware synthesis if cloud LLM credentials aren't active.
 */
export async function runKiroAgentTask(params: {
  agentName: string;
  phase: string;
  systemPrompt: string;
  userPrompt: string;
  fallbackText: string;
  maxTokens?: number;
}): Promise<AgentExecutionResult> {
  const kiroCli = await tryKiroCli(`${params.systemPrompt}\n\n${params.userPrompt}`);
  if (kiroCli) return kiroCli;

  const bedrock = await tryAwsBedrock(params.systemPrompt, params.userPrompt, params.maxTokens ?? 2800);
  if (bedrock) return bedrock;

  const vertex = await tryVertexAi(params.systemPrompt, params.userPrompt);
  if (vertex) return vertex;

  return {
    backend: 'epic-aware-synthesizer',
    model: `${params.agentName} (offline epic parser)`,
    text: params.fallbackText,
  };
}
