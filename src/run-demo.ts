/**
 * End-to-End SDD Lifecycle Verification & Demo Runner (Book Library Management · github.com/ajanardhanan).
 * Runs TWO real EpicLifecycleWorkflows so the user can immediately explore:
 *   1. epic-LIB-201 (COMPLETED full A -> K with live GitHub RFC repo discovery, G1 loop + F -> E build loop)
 *   2. epic-LIB-202 (LIVE PAUSED at Gate G1 so you can review RFC-discovered library repos and Approve/Adjust)
 */
import { Client, Connection } from '@temporalio/client';
import {
  EpicLifecycleWorkflow,
  epicIntakeSignal,
  getLifecycleStatusQuery,
  prDecisionSignal,
  qaSignOffSignal,
  rfcDecisionSignal,
  specDecisionSignal,
} from './workflows';

const TASK_QUEUE = 'sdd-lifecycle';
const TEMPORAL_ADDRESS = process.env.TEMPORAL_ADDRESS ?? '127.0.0.1:7233';

function sleep(ms: number) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitForGate(handle: any, gate: string) {
  for (let i = 0; i < 180; i++) {
    const st = await handle.query(getLifecycleStatusQuery);
    if (st.pendingGate === gate) return st;
    await sleep(400);
  }
  throw new Error(`Timed out waiting for gate ${gate}`);
}

async function main() {
  const connection = await Connection.connect({ address: TEMPORAL_ADDRESS });
  const client = new Client({ connection, namespace: 'default' });

  // =========================================================================
  // DEMO 1: Full End-to-End A -> K (Book Library Overdue Fines & Member Suspension)
  // =========================================================================
  const epic1 = {
    epicKey: 'LIB-201',
    title: 'Overdue Book Return Fine Escalation & Member Auto-Suspension',
    goal: 'Escalate overdue loan fine calculation to $5/day, auto-suspend members whose penalty balance reaches $10, and send SMS/Email receipt alerts while keeping baseline SQS workers isolated.',
    owner: 'anil@platform.dev',
    team: 'Book Lending & Penalties',
    agent: 'AWS Kiro' as const,
    githubOrg: 'ajanardhanan',
    hasSchemaMigration: true,
    simulateBuildFailureOnce: true, // Proves real Phase F -> E self-healing loop!
    autoApproveGates: false,
  };

  console.log('>>> 1. Starting epic-LIB-201 via idempotent signalWithStart...');
  const h1 = await client.workflow.signalWithStart(EpicLifecycleWorkflow, {
    workflowId: `epic-${epic1.epicKey}`,
    taskQueue: TASK_QUEUE,
    args: [epic1],
    signal: epicIntakeSignal,
    signalArgs: [epic1],
  });

  await waitForGate(h1, 'G1');
  console.log('>>> 2. At Gate G1: Simulating Architect requesting RFC change (B -> B loop)...');
  await h1.signal(rfcDecisionSignal, {
    approved: false,
    reviewer: 'chief-architect@platform.dev',
    feedback: 'Align Section 4 expand->migrate->contract rollout with spec-repo governance and add SNS zero-draining EARS rule',
  });
  await sleep(1200);

  await waitForGate(h1, 'G1');
  console.log('>>> 3. At Gate G1 (v2): Approving revised RFC...');
  await h1.signal(rfcDecisionSignal, { approved: true, reviewer: 'chief-architect@platform.dev' });

  const stG2 = await waitForGate(h1, 'G2');
  console.log(`>>> 4. At Gate G2: Approving RFC-discovered github.com/ajanardhanan repos (${stG2.repos.join(', ')})...`);
  for (const repo of stG2.repos) {
    await h1.signal(specDecisionSignal, { repo, approved: true, reviewer: `codeowner-${repo}@platform.dev` });
  }

  console.log('>>> 5. Running D (Sandbox) -> E (Codegen) -> F (Build FAIL -> loops to E!) -> F (Build PASS) -> G (Deploy) -> H (Tests)...');
  await waitForGate(h1, 'G3');
  console.log('>>> 6. At Gate G3: All 5 sandbox test suites GREEN! Signing off QA...');
  await h1.signal(qaSignOffSignal, { approved: true, reviewer: 'qa-lead@platform.dev' });

  const stG4 = await waitForGate(h1, 'G4');
  console.log(`>>> 7. At Gate G4: Approving all ${stG4.repos.length} Child PrReviewWorkflow PRs...`);
  for (const repo of stG4.repos) {
    await h1.signal(prDecisionSignal, { repo, approved: true, reviewer: `codeowner-${repo}@platform.dev` });
  }

  const finalState = await h1.result();
  console.log(`\n[PASS] ${finalState.workflowId} COMPLETED A -> K!`);
  console.log(`  - RFC Versions (G1 loop):     v${finalState.rfcVersion}`);
  console.log(`  - Discovered Library Repos:   ${finalState.repos.join(', ')}`);
  console.log(`  - Build Attempts (F->E loop): ${finalState.buildAttempt}`);
  console.log(`  - Child Workflows Spawned:    ${finalState.childWorkflows.length}`);
  console.log(`  - Timeline Audit Events:      ${finalState.timeline.length}`);
  console.log(`  - Final Status:               ${finalState.overallStatus} (${finalState.currentPhaseLabel})`);

  // =========================================================================
  // DEMO 2: Live interactive Book Library epic PAUSED at Gate G1!
  // =========================================================================
  const epic2 = {
    epicKey: 'LIB-202',
    title: 'Book Waitlist Hold Expiration, Quarantine Check & Pickup Alerts',
    goal: 'Automatically expire unclaimed book waitlist holds after 48 hours, quarantine damaged returned copies in the catalog, and notify the next queued patron via Email/SMS.',
    owner: 'anil@platform.dev',
    team: 'Book Catalog & Experience',
    agent: 'AWS Kiro' as const,
    githubOrg: 'ajanardhanan',
    hasSchemaMigration: true,
    simulateBuildFailureOnce: false,
    simulateTestFailureOnce: true,
    autoApproveGates: false,
  };

  console.log('\n>>> 8. Starting live interactive epic-LIB-202 (will pause at Gate G1 for you to review discovered repos in the Console!)...');
  const h2 = await client.workflow.signalWithStart(EpicLifecycleWorkflow, {
    workflowId: `epic-${epic2.epicKey}`,
    taskQueue: TASK_QUEUE,
    args: [epic2],
    signal: epicIntakeSignal,
    signalArgs: [epic2],
  });
  const st2 = await waitForGate(h2, 'G1');
  console.log(`[READY FOR LIVE DEMO] ${st2.workflowId} is paused at ${st2.currentPhaseLabel} (${st2.pendingGate}) with discovered repos: ${st2.repos.join(', ')}`);
  console.log('  - Traceability Console: http://localhost:8090');
  console.log('  - SDD WF Orchestrator UI: http://localhost:8233');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
