export type PhaseKey = 'A' | 'B' | 'C' | 'D' | 'E' | 'F' | 'G' | 'H' | 'I' | 'J' | 'K';

export type PhaseStatus = 'PENDING' | 'RUNNING' | 'WAITING_GATE' | 'LOOPED' | 'COMPLETED' | 'FAILED';

export type GateId = 'G1' | 'G2' | 'G3' | 'G4' | 'PR_CLOSE' | 'NONE';

export interface EpicIntakeInput {
  epicKey: string;
  title: string;
  goal: string;
  owner: string;
  team: string;
  agent: 'AWS Kiro' | 'Claude Code';
  /** Optional override; normally left empty so Phase B (RFC) discovers impacted repos automatically */
  repos?: string[];
  /** Optional uploaded file containing full epic details (.md, .txt, .json, .yaml) */
  epicFileName?: string;
  epicDocument?: string;
  /** Optional real GitHub integration (pushes real branches & opens PRs when GITHUB_TOKEN is available) */
  githubOrg?: string;
  pushToGitHub?: boolean;
  hasSchemaMigration?: boolean;
  /** Optional demo toggles to showcase self-healing loops */
  simulateBuildFailureOnce?: boolean;
  simulateTestFailureOnce?: boolean;
  /** Optional: auto-approve gates after short delay for hands-free demo runs */
  autoApproveGates?: boolean;
}

export interface GateDecision {
  approved: boolean;
  reviewer: string;
  feedback?: string;
  /** Optional at Gate G1: architect can confirm or adjust the RFC-discovered repository list */
  confirmedRepos?: string[];
}

export interface RepoGateDecision extends GateDecision {
  repo: string;
}

export interface PrClosedEvent {
  repo: string;
  merged: boolean;
  closedBy: string;
}

export interface PhaseRecord {
  key: PhaseKey;
  name: string;
  gate?: 'G1' | 'G2' | 'G3' | 'G4';
  status: PhaseStatus;
  attempts: number;
  startedAt?: string;
  completedAt?: string;
  summary?: string;
  artifacts?: Record<string, unknown>;
}

export interface TimelineEvent {
  timestamp: string;
  phase: PhaseKey;
  actor: string;
  type: 'PHASE_START' | 'ACTIVITY' | 'CHILD_WORKFLOW' | 'GATE_WAIT' | 'GATE_DECISION' | 'LOOP' | 'TIMER' | 'SAGA' | 'COMPLETED';
  message: string;
}

export interface ChildWorkflowRef {
  workflowId: string;
  kind: 'RepoWorkflow' | 'SandboxWorkflow' | 'PrReviewWorkflow';
  repo?: string;
  status: 'RUNNING' | 'WAITING_GATE' | 'COMPLETED' | 'CHANGES_REQUESTED';
}

export interface EpicLifecycleState {
  workflowId: string;
  epicKey: string;
  title: string;
  goal: string;
  owner: string;
  team: string;
  agent: 'AWS Kiro' | 'Claude Code';
  agentBackend?: string;
  epicFileName?: string;
  githubOrg?: string;
  pushToGitHub?: boolean;
  repos: string[];
  currentPhase: PhaseKey;
  currentPhaseLabel: string;
  overallStatus: 'RUNNING' | 'WAITING_GATE' | 'COMPLETED' | 'FAILED';
  pendingGate: GateId;
  pendingGateDetail: string;
  pendingRepos: string[];
  sandboxNamespace?: string;
  drydockSandboxId?: string;
  drydockUrl?: string;
  registeredWithDryDock?: boolean;
  rfcVersion: number;
  rfcPrUrl?: string;
  rfcMerged?: boolean;
  buildAttempt: number;
  testAttempt: number;
  phases: Record<PhaseKey, PhaseRecord>;
  childWorkflows: ChildWorkflowRef[];
  prs: Record<string, { prNumber: number; url: string; realGitHubPr?: boolean; status: 'OPEN' | 'APPROVED' | 'MERGED' | 'CLOSED_UNMERGED'; aiReviewSummary?: string }>;
  timeline: TimelineEvent[];
  startedAt: string;
  updatedAt: string;
  completedAt?: string;
}

export interface RepoWorkflowInput {
  epicKey: string;
  title: string;
  repo: string;
  rfcId: string;
  rfcMarkdown?: string;
  epicDocument?: string;
  githubOrg?: string;
  pushToGitHub?: boolean;
  agent: 'AWS Kiro' | 'Claude Code';
  revision?: number;
  feedback?: string;
  autoApprove?: boolean;
}

export interface RepoWorkflowResult {
  repo: string;
  repoUrl?: string;
  domain?: string;
  kind?: string;
  dataStores?: string[];
  skillsLoaded?: string[];
  addressedFeedback?: string | null;
  requirementsIds: string[];
  specPrNumber: number;
  specPrUrl: string;
  specBranch: string;
  realGitHubPr?: boolean;
  specMerged?: boolean;
  specMergeSha?: string;
  specMarkdown: string;
  agentBackend: string;
  jiraSubTaskKey: string;
  revisions: number;
  approvedBy: string;
}

export interface SandboxWorkflowInput {
  epicKey: string;
  owner: string;
  team: string;
  repos: string[];
  githubOrg?: string;
  hasSchemaMigration: boolean;
}

export interface SandboxWorkflowResult {
  namespace: string;
  drydockSandboxId: string;
  drydockUrl?: string;
  baggageHeader: string;
  estimatedHourlyCostUsd: number;
  registeredWithDryDock: boolean;
  expiresAt?: string;
  routingTable?: Record<string, string>;
  snsFilterCount?: number;
  dataIsolationActionsCount?: number;
}

export interface PrReviewWorkflowInput {
  epicKey: string;
  title: string;
  repo: string;
  branch: string;
  sandboxNamespace: string;
  evidenceId: string;
  generatedCode?: string;
  epicDocument?: string;
  githubOrg?: string;
  pushToGitHub?: boolean;
  agent: 'AWS Kiro' | 'Claude Code';
  attempt: number;
  autoApprove?: boolean;
}

export interface PrReviewWorkflowResult {
  repo: string;
  prNumber: number;
  prUrl: string;
  realGitHubPr?: boolean;
  approved: boolean;
  reviewer: string;
  feedback?: string;
  aiReviewSummary: string;
  aiReviewMarkdown: string;
  agentBackend: string;
}
