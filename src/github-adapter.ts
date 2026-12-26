/**
 * Real GitHub REST API Adapter for Spec-Driven Lifecycle Orchestrator.
 *
 * When `pushToGitHub: true` and `GITHUB_TOKEN` (or local `gh auth token`) is available:
 *   - Phase C: Creates spec branch, commits requirements.md / design.md / tasks.md, opens real Spec PR
 *   - Phase E: Creates code branch, commits generated implementation + tests (NO PR yet, per SDD lifecycle)
 *   - Phase I: Opens real Pull Request with Phase H test evidence & posts AI PR Review comment
 */
import { execFileSync } from 'node:child_process';

export interface GitHubFileCommit {
  path: string;
  content: string;
}

export interface GitHubBranchResult {
  pushed: boolean;
  repoFullName: string;
  branch: string;
  commitSha?: string;
  branchUrl?: string;
  note?: string;
}

export interface GitHubPrResult {
  created: boolean;
  repoFullName: string;
  prNumber: number;
  prUrl: string;
  note?: string;
}

export interface GitHubMergeResult {
  merged: boolean;
  repoFullName: string;
  prNumber: number;
  prUrl: string;
  sha?: string;
  branchDeleted?: boolean;
  note?: string;
}

export interface DiscoveredGitHubRepo {
  repo: string;
  fullName: string;
  repoUrl: string;
  defaultBranch: string;
  description: string;
  language: string;
  updatedAt: string;
  domain: string;
  kind: 'http-api' | 'async-worker';
  dependsOn: string[];
  dataStores: string[];
  readmeSnippet: string;
  agentsMd?: string;
  specsMd?: string;
  drydockYaml?: string;
  skillsLoaded: string[];
}

export interface GitHubOrgContext {
  org: string;
  orgUrl: string;
  discoverySource: 'github-live' | 'github-cached-fallback';
  fetchedAt: string;
  governanceRepo: string;
  rfcTemplateMd: string;
  componentSchemaMd: string;
  governanceSources: string[];
  repos: DiscoveredGitHubRepo[];
}

const KNOWN_LIBRARY_REPOS = [
  'aws-serverless-books-api-sample',
  'aws-serverless-members-api-sample',
  'aws-serverless-loans-api-sample',
  'aws-serverless-fines-worker-sample',
  'aws-serverless-notifications-worker-sample',
];

const orgContextCache = new Map<string, { expiresAt: number; ctx: GitHubOrgContext }>();

async function fetchRawGitHubFile(owner: string, repo: string, branch: string, filePath: string): Promise<string | null> {
  try {
    const url = `https://raw.githubusercontent.com/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}/${encodeURIComponent(branch)}/${filePath}`;
    const res = await fetch(url, { signal: AbortSignal.timeout(4000) });
    if (!res.ok) return null;
    const text = await res.text();
    return text.trim() ? text : null;
  } catch {
    return null;
  }
}

function inferDomainAndKind(repo: string, description: string, drydockYaml?: string, readme?: string): {
  domain: string;
  kind: 'http-api' | 'async-worker';
  dependsOn: string[];
  dataStores: string[];
} {
  const domainMatch = drydockYaml?.match(/^domain:\s*(.+)$/m);
  const kindMatch = drydockYaml?.match(/^kind:\s*(.+)$/m);
  const combined = `${repo} ${description} ${readme ?? ''}`.toLowerCase();

  let domain = domainMatch ? domainMatch[1].trim() : 'library-platform';
  if (!domainMatch) {
    if (combined.includes('books')) domain = 'book-catalog';
    else if (combined.includes('loans') || combined.includes('reservation')) domain = 'book-lending';
    else if (combined.includes('members')) domain = 'library-members';
    else if (combined.includes('fines')) domain = 'fines-ledger';
    else if (combined.includes('notifications')) domain = 'member-notifications';
  }

  const isWorker = kindMatch
    ? /worker|async|sqs/i.test(kindMatch[1])
    : /worker|sns|sqs/i.test(repo) || /sns\s*->\s*sqs|sns\s*→\s*sqs/i.test(combined);

  const dependsOn: string[] = [];
  if (repo.includes('loans')) dependsOn.push('aws-serverless-books-api-sample', 'aws-serverless-members-api-sample');
  if (repo.includes('fines')) dependsOn.push('aws-serverless-loans-api-sample', 'aws-serverless-members-api-sample');
  if (repo.includes('notifications')) dependsOn.push('aws-serverless-loans-api-sample', 'aws-serverless-fines-worker-sample', 'aws-serverless-books-api-sample');

  const dataStores: string[] = [];
  if (/dynamodb/i.test(`${drydockYaml ?? ''} ${readme ?? ''}`)) dataStores.push('DynamoDB');
  if (/aurora|postgres/i.test(`${drydockYaml ?? ''} ${readme ?? ''}`)) dataStores.push('Aurora PostgreSQL');
  if (/redis/i.test(`${drydockYaml ?? ''} ${readme ?? ''}`)) dataStores.push('Redis');
  if (/cockroach/i.test(`${drydockYaml ?? ''} ${readme ?? ''}`)) dataStores.push('CockroachDB');
  if (/sns|sqs/i.test(`${drydockYaml ?? ''} ${readme ?? ''}`)) dataStores.push('SNS->SQS');

  return {
    domain,
    kind: isWorker ? 'async-worker' : 'http-api',
    dependsOn,
    dataStores,
  };
}

/**
 * Live GitHub Organization Discovery for Phase A / Phase B (RFC) / Phase C (Specs).
 * Queries github.com/<org> for live Book Library repositories and loads:
 *   - Org-wide governance & RFC template from <org>/spec-repo
 *   - Per-repo README.md, drydock.yaml, AGENTS.md, and SPECS.md
 */
export async function discoverGitHubOrgContext(org = 'ajanardhanan'): Promise<GitHubOrgContext> {
  const cached = orgContextCache.get(org);
  if (cached && cached.expiresAt > Date.now()) {
    return cached.ctx;
  }

  const token = resolveGitHubToken();
  const headers: Record<string, string> = {
    Accept: 'application/vnd.github+json',
    'X-GitHub-Api-Version': '2022-11-28',
    'User-Agent': 'sdd-lifecycle-orchestrator',
  };
  if (token) headers.Authorization = `Bearer ${token}`;

  let rawRepos: Array<{
    name: string;
    full_name: string;
    html_url: string;
    default_branch?: string;
    description?: string | null;
    language?: string | null;
    updated_at?: string;
  }> = [];
  let discoverySource: 'github-live' | 'github-cached-fallback' = 'github-cached-fallback';

  try {
    const res = await fetch(`https://api.github.com/users/${encodeURIComponent(org)}/repos?per_page=100&sort=updated`, {
      headers,
      signal: AbortSignal.timeout(6000),
    });
    if (res.ok) {
      const json = (await res.json()) as any[];
      if (Array.isArray(json) && json.length > 0) {
        rawRepos = json;
        discoverySource = 'github-live';
      }
    }
  } catch {
    // Fall back to known library repos below while still fetching live raw files
  }

  // Filter to Book Library Management microservice repos in the org
  let appRepos = rawRepos.filter((r) =>
    /^aws-serverless-.*-sample$/i.test(r.name) ||
    /library|books-api|loans-api|members-api|fines-worker|notifications-worker/i.test(`${r.name} ${r.description ?? ''}`)
  );

  // Exclude orchestrator / platform repos themselves
  appRepos = appRepos.filter((r) => !/^(sdd-lifecycle-orchestrator|sdd-temporal|drydock-platform|drydock-deploy-platform|spec-repo)$/i.test(r.name));

  if (appRepos.length === 0) {
    appRepos = KNOWN_LIBRARY_REPOS.map((name) => ({
      name,
      full_name: `${org}/${name}`,
      html_url: `https://github.com/${org}/${name}`,
      default_branch: 'main',
      description: '',
      language: 'TypeScript',
      updated_at: new Date().toISOString(),
    }));
  }

  // Fetch org-wide governance & RFC template from <org>/spec-repo in parallel with per-repo metadata
  const [rfcTemplateRaw, componentSchemaRaw, discoveredRepos] = await Promise.all([
    fetchRawGitHubFile(org, 'spec-repo', 'main', 'governance/cross-repo-rfc-template.md'),
    fetchRawGitHubFile(org, 'spec-repo', 'main', 'governance/component-metadata.schema.md'),
    Promise.all(
      appRepos.map(async (r): Promise<DiscoveredGitHubRepo> => {
        const branch = r.default_branch || 'main';
        const [readme, drydockYaml, agentsMd, specsMd] = await Promise.all([
          fetchRawGitHubFile(org, r.name, branch, 'README.md'),
          fetchRawGitHubFile(org, r.name, branch, 'drydock.yaml'),
          fetchRawGitHubFile(org, r.name, branch, 'AGENTS.md'),
          fetchRawGitHubFile(org, r.name, branch, 'SPECS.md'),
        ]);

        const skillsLoaded: string[] = [];
        if (readme) skillsLoaded.push(`${org}/${r.name}/README.md`);
        if (drydockYaml) skillsLoaded.push(`${org}/${r.name}/drydock.yaml`);
        if (agentsMd) skillsLoaded.push(`${org}/${r.name}/AGENTS.md`);
        if (specsMd) skillsLoaded.push(`${org}/${r.name}/SPECS.md`);

        const meta = inferDomainAndKind(r.name, r.description ?? '', drydockYaml ?? undefined, readme ?? undefined);
        return {
          repo: r.name,
          fullName: r.full_name || `${org}/${r.name}`,
          repoUrl: r.html_url || `https://github.com/${org}/${r.name}`,
          defaultBranch: branch,
          description: r.description || (readme ? readme.split(/\r?\n/).find((l) => l.trim() && !l.startsWith('#'))?.trim() || '' : ''),
          language: r.language || 'TypeScript',
          updatedAt: r.updated_at || new Date().toISOString(),
          domain: meta.domain,
          kind: meta.kind,
          dependsOn: meta.dependsOn,
          dataStores: meta.dataStores,
          readmeSnippet: (readme ?? '').slice(0, 1400),
          agentsMd: agentsMd ? agentsMd.slice(0, 1400) : undefined,
          specsMd: specsMd ? specsMd.slice(0, 1000) : undefined,
          drydockYaml: drydockYaml ? drydockYaml.slice(0, 900) : undefined,
          skillsLoaded,
        };
      })
    ),
  ]);

  // Sort repos in stable dependency order: books -> members -> loans -> fines -> notifications
  const orderWeight = (name: string) => {
    if (name.includes('books')) return 1;
    if (name.includes('members')) return 2;
    if (name.includes('loans')) return 3;
    if (name.includes('fines')) return 4;
    if (name.includes('notifications')) return 5;
    return 10;
  };
  discoveredRepos.sort((a, b) => orderWeight(a.repo) - orderWeight(b.repo) || a.repo.localeCompare(b.repo));

  const governanceSources: string[] = [];
  if (rfcTemplateRaw) governanceSources.push(`${org}/spec-repo/governance/cross-repo-rfc-template.md`);
  if (componentSchemaRaw) governanceSources.push(`${org}/spec-repo/governance/component-metadata.schema.md`);
  for (const r of discoveredRepos) {
    for (const s of r.skillsLoaded) {
      if (/AGENTS\.md|SPECS\.md|drydock\.yaml/i.test(s)) governanceSources.push(s);
    }
  }

  const ctx: GitHubOrgContext = {
    org,
    orgUrl: `https://github.com/${org}`,
    discoverySource: discoverySource === 'github-live' || governanceSources.length > 0 ? 'github-live' : 'github-cached-fallback',
    fetchedAt: new Date().toISOString(),
    governanceRepo: `${org}/spec-repo`,
    rfcTemplateMd: rfcTemplateRaw ?? '',
    componentSchemaMd: componentSchemaRaw ?? '',
    governanceSources,
    repos: discoveredRepos,
  };

  orgContextCache.set(org, { expiresAt: Date.now() + 5 * 60_000, ctx });
  return ctx;
}

const REPO_PRIMARY_FILES: Record<string, { codeFile: string; testFile: string; extraFiles: string[] }> = {
  'aws-serverless-members-api-sample': {
    codeFile: 'src/index.ts',
    testFile: 'tests/service.test.ts',
    extraFiles: ['package.json'],
  },
  'aws-serverless-fines-worker-sample': {
    codeFile: 'src/index.ts',
    testFile: 'tests/service.test.ts',
    extraFiles: ['package.json'],
  },
  'aws-serverless-notifications-worker-sample': {
    codeFile: 'src/index.ts',
    testFile: 'tests/service.test.ts',
    extraFiles: ['package.json'],
  },
  'aws-serverless-books-api-sample': {
    codeFile: 'src/books/create/isbn.ts',
    testFile: 'src/books/tests/epic-spec.test.ts',
    extraFiles: ['src/books/create/index.ts'],
  },
  'aws-serverless-loans-api-sample': {
    codeFile: 'src/handlers/eligibility.ts',
    testFile: 'tests/eligibility-epic.test.ts',
    extraFiles: ['src/handlers/create-loan.ts', 'src/handlers/fine.ts'],
  },
};

export interface RepoSourceBundle {
  codeFile: string;
  testFile: string;
  files: Array<{ path: string; content: string }>;
}

/**
 * Fetches the REAL existing application source and test files from github.com/<org>/<repo>
 * so Phase E (Codegen) can read and modify actual repository code instead of writing stubs.
 */
export async function fetchRepoSourceBundle(org: string, repo: string, branch = 'main'): Promise<RepoSourceBundle> {
  const plan = REPO_PRIMARY_FILES[repo] ?? {
    codeFile: 'src/index.ts',
    testFile: 'tests/service.test.ts',
    extraFiles: ['package.json'],
  };

  const candidates = [plan.codeFile, plan.testFile, ...plan.extraFiles];
  const fetched = await Promise.all(
    candidates.map(async (path) => ({
      path,
      content: await fetchRawGitHubFile(org, repo, branch, path),
    }))
  );

  const files = fetched
    .filter((f): f is { path: string; content: string } => typeof f.content === 'string' && f.content.length > 0)
    .map((f) => ({ path: f.path, content: f.content }));

  return {
    codeFile: plan.codeFile,
    testFile: plan.testFile,
    files,
  };
}

let cachedToken: string | null | undefined;

export function resolveGitHubToken(): string | null {
  if (process.env.GITHUB_TOKEN) return process.env.GITHUB_TOKEN.trim();
  if (cachedToken !== undefined) return cachedToken;
  try {
    const ghPath = process.env.GH_EXE || `${process.env.LOCALAPPDATA}\\Programs\\gh\\bin\\gh.exe`;
    const out = execFileSync(ghPath, ['auth', 'token'], { encoding: 'utf8', timeout: 4000 }).trim();
    cachedToken = out || null;
  } catch {
    try {
      const out = execFileSync('gh', ['auth', 'token'], { encoding: 'utf8', timeout: 4000 }).trim();
      cachedToken = out || null;
    } catch {
      cachedToken = null;
    }
  }
  return cachedToken;
}

async function ghApi<T>(token: string, path: string, init: RequestInit = {}): Promise<{ ok: boolean; status: number; data: T }> {
  const res = await fetch(`https://api.github.com${path}`, {
    ...init,
    headers: {
      Authorization: `Bearer ${token}`,
      Accept: 'application/vnd.github+json',
      'X-GitHub-Api-Version': '2022-11-28',
      'Content-Type': 'application/json',
      ...(init.headers ?? {}),
    },
  });
  const text = await res.text();
  let data: any = {};
  try {
    data = text ? JSON.parse(text) : {};
  } catch {
    data = { raw: text };
  }
  return { ok: res.ok, status: res.status, data };
}

/**
 * Ensures branch exists from default branch and commits 1+ files cleanly via GitHub Contents API.
 */
export async function pushFilesToBranch(params: {
  owner: string;
  repo: string;
  branch: string;
  commitMessage: string;
  files: GitHubFileCommit[];
}): Promise<GitHubBranchResult> {
  const repoFullName = `${params.owner}/${params.repo}`;
  const token = resolveGitHubToken();
  if (!token) {
    return { pushed: false, repoFullName, branch: params.branch, note: 'GITHUB_TOKEN not configured (simulated push)' };
  }

  // 1. Check repo exists & discover default branch
  const repoRes = await ghApi<{ default_branch?: string }>(token, `/repos/${repoFullName}`);
  if (!repoRes.ok || !repoRes.data.default_branch) {
    return {
      pushed: false,
      repoFullName,
      branch: params.branch,
      note: `GitHub repo ${repoFullName} not found or inaccessible (HTTP ${repoRes.status}); recorded locally`,
    };
  }
  const baseBranch = repoRes.data.default_branch;

  // 2. Get base branch SHA
  const refRes = await ghApi<{ object?: { sha: string } }>(token, `/repos/${repoFullName}/git/ref/heads/${encodeURIComponent(baseBranch)}`);
  if (!refRes.ok || !refRes.data.object?.sha) {
    return { pushed: false, repoFullName, branch: params.branch, note: `Failed to read base ref ${baseBranch}` };
  }
  const baseSha = refRes.data.object.sha;

  // 3. Create branch if it doesn't already exist
  const existingBranch = await ghApi(token, `/repos/${repoFullName}/git/ref/heads/${encodeURIComponent(params.branch)}`);
  if (!existingBranch.ok) {
    await ghApi(token, `/repos/${repoFullName}/git/refs`, {
      method: 'POST',
      body: JSON.stringify({ ref: `refs/heads/${params.branch}`, sha: baseSha }),
    });
  }

  // 4. Upsert each file onto the branch
  let latestSha = baseSha;
  for (const file of params.files) {
    const encodedPath = file.path.split('/').map(encodeURIComponent).join('/');
    const existingFile = await ghApi<{ sha?: string }>(
      token,
      `/repos/${repoFullName}/contents/${encodedPath}?ref=${encodeURIComponent(params.branch)}`
    );
    const putRes = await ghApi<{ commit?: { sha: string } }>(
      token,
      `/repos/${repoFullName}/contents/${encodedPath}`,
      {
        method: 'PUT',
        body: JSON.stringify({
          message: params.commitMessage,
          content: Buffer.from(file.content, 'utf8').toString('base64'),
          branch: params.branch,
          ...(existingFile.ok && existingFile.data.sha ? { sha: existingFile.data.sha } : {}),
        }),
      }
    );
    if (putRes.ok && putRes.data.commit?.sha) {
      latestSha = putRes.data.commit.sha;
    }
  }

  return {
    pushed: true,
    repoFullName,
    branch: params.branch,
    commitSha: latestSha.slice(0, 8),
    branchUrl: `https://github.com/${repoFullName}/tree/${encodeURIComponent(params.branch)}`,
  };
}

/**
 * Opens (or reuses existing open) GitHub Pull Request and optionally posts an AI review comment.
 */
export async function openOrUpdatePullRequest(params: {
  owner: string;
  repo: string;
  headBranch: string;
  title: string;
  body: string;
  reviewComment?: string;
}): Promise<GitHubPrResult> {
  const repoFullName = `${params.owner}/${params.repo}`;
  const fallbackPrNum = 1400 + Math.abs(params.repo.split('').reduce((a, c) => a + c.charCodeAt(0), 0) % 400);
  const fallbackUrl = `https://github.com/${repoFullName}/pull/${fallbackPrNum}`;
  const token = resolveGitHubToken();

  if (!token) {
    return { created: false, repoFullName, prNumber: fallbackPrNum, prUrl: fallbackUrl, note: 'GITHUB_TOKEN not configured' };
  }

  const repoRes = await ghApi<{ default_branch?: string }>(token, `/repos/${repoFullName}`);
  if (!repoRes.ok || !repoRes.data.default_branch) {
    return { created: false, repoFullName, prNumber: fallbackPrNum, prUrl: fallbackUrl, note: `Repo ${repoFullName} not accessible` };
  }
  const baseBranch = repoRes.data.default_branch;

  // Check if PR already open for this head branch
  const listRes = await ghApi<Array<{ number: number; html_url: string }>>(
    token,
    `/repos/${repoFullName}/pulls?state=open&head=${encodeURIComponent(`${params.owner}:${params.headBranch}`)}`
  );

  let prNumber = fallbackPrNum;
  let prUrl = fallbackUrl;

  if (listRes.ok && Array.isArray(listRes.data) && listRes.data.length > 0) {
    prNumber = listRes.data[0].number;
    prUrl = listRes.data[0].html_url;
    // Keep PR title and body fresh on revision loops (G1 / G2 / G4)
    await ghApi(token, `/repos/${repoFullName}/pulls/${prNumber}`, {
      method: 'PATCH',
      body: JSON.stringify({ title: params.title, body: params.body }),
    });
  } else {
    const createRes = await ghApi<{ number?: number; html_url?: string }>(token, `/repos/${repoFullName}/pulls`, {
      method: 'POST',
      body: JSON.stringify({
        title: params.title,
        head: params.headBranch,
        base: baseBranch,
        body: params.body,
      }),
    });
    if (!createRes.ok || !createRes.data.number || !createRes.data.html_url) {
      return {
        created: false,
        repoFullName,
        prNumber: fallbackPrNum,
        prUrl: fallbackUrl,
        note: `Could not create PR on ${repoFullName} (HTTP ${createRes.status})`,
      };
    }
    prNumber = createRes.data.number;
    prUrl = createRes.data.html_url;
  }

  if (params.reviewComment) {
    await ghApi(token, `/repos/${repoFullName}/issues/${prNumber}/comments`, {
      method: 'POST',
      body: JSON.stringify({ body: params.reviewComment }),
    });
  }

  return { created: true, repoFullName, prNumber, prUrl };
}

/**
 * Merges a GitHub Pull Request via squash merge (with brief retry for GitHub mergeability check)
 * and optionally cleans up the head branch.
 */
export async function mergePullRequest(params: {
  owner: string;
  repo: string;
  prNumber: number;
  commitTitle: string;
  commitMessage?: string;
  deleteBranch?: string;
}): Promise<GitHubMergeResult> {
  const repoFullName = `${params.owner}/${params.repo}`;
  const prUrl = `https://github.com/${repoFullName}/pull/${params.prNumber}`;
  const token = resolveGitHubToken();

  if (!token) {
    return { merged: false, repoFullName, prNumber: params.prNumber, prUrl, note: 'GITHUB_TOKEN not configured' };
  }

  let lastStatus = 0;
  let lastMessage = '';

  for (let attempt = 1; attempt <= 4; attempt++) {
    const mergeRes = await ghApi<{ merged?: boolean; sha?: string; message?: string }>(
      token,
      `/repos/${repoFullName}/pulls/${params.prNumber}/merge`,
      {
        method: 'PUT',
        body: JSON.stringify({
          merge_method: 'squash',
          commit_title: params.commitTitle,
          commit_message: params.commitMessage ?? '',
        }),
      }
    );

    if (mergeRes.ok && mergeRes.data.merged) {
      let branchDeleted = false;
      if (params.deleteBranch) {
        const delRes = await ghApi(
          token,
          `/repos/${repoFullName}/git/refs/heads/${encodeURIComponent(params.deleteBranch)}`,
          { method: 'DELETE' }
        );
        branchDeleted = delRes.ok;
      }
      return {
        merged: true,
        repoFullName,
        prNumber: params.prNumber,
        prUrl,
        sha: mergeRes.data.sha?.slice(0, 8),
        branchDeleted,
      };
    }

    lastStatus = mergeRes.status;
    lastMessage = String(mergeRes.data?.message ?? '');

    // Check if PR was already merged idempotently
    const checkRes = await ghApi<{ merged?: boolean; merge_commit_sha?: string }>(
      token,
      `/repos/${repoFullName}/pulls/${params.prNumber}`
    );
    if (checkRes.ok && checkRes.data.merged) {
      return {
        merged: true,
        repoFullName,
        prNumber: params.prNumber,
        prUrl,
        sha: checkRes.data.merge_commit_sha?.slice(0, 8),
        note: 'Already merged',
      };
    }

    // Retry briefly if GitHub is still computing mergeability (HTTP 405 / 409)
    if (attempt < 4 && (mergeRes.status === 405 || mergeRes.status === 409)) {
      await new Promise((r) => setTimeout(r, 1500));
      continue;
    }
    break;
  }

  return {
    merged: false,
    repoFullName,
    prNumber: params.prNumber,
    prUrl,
    note: `GitHub merge failed (HTTP ${lastStatus}): ${lastMessage}`,
  };
}
