# Spec-Driven Lifecycle Orchestrator — Temporal End-to-End Orchestration

End-to-end Temporal implementation of an 11-phase **Spec-Driven Development Lifecycle (`A → K`: Epic Intake → Merge to `main` → Namespace Cleanup)**, grounded live in `github.com/ajanardhanan` Book Library repositories and `spec-repo` governance, complete with:

- **Parent Workflow:** `EpicLifecycleWorkflow` (`epic-<key>`, started idempotently via `signalWithStart`)
- **Child Workflows:**
  - `RepoWorkflow ×N` (Phase C — EARS `requirements.md`, `design.md`, `tasks.md`, cross-repo contract check, Jira sub-tasks)
  - `SandboxWorkflow` (Phase D — precheck, namespace provisioning with **Saga compensation**, config seeding, DryDock registration)
  - `PrReviewWorkflow ×N` (Phase I — evidenced PR opening, checks, AI PR review)
- **4 Human-in-the-Loop Gates (`G1`–`G4`):** Durable Temporal Signal waits (`rfcDecision`, `specDecision`, `qaSignOff`, `prDecision`), reminder timers, and full feedback loops (`B→B`, `C→C`, `F→E`, `H→E`, `I→E→F→G→H`).
- **Real-Time Traceability:**
  - Custom Temporal Search Attributes (`EpicKey`, `CurrentPhase`, `PendingGate`, `Owner`)
  - Live Query (`getLifecycleStatus`) + Official Temporal Web UI (`/temporal-ui/` on Cloud Run, `:8233` locally)
  - Interactive 11-Phase Traceability & Gate Approval Console (`/` on Cloud Run, `:8090` locally)

## Local Quick Start
```bash
npm install
npm run temporal   # Terminal 1: Temporal Server (:7233) + Web UI (:8233)
npm run worker     # Terminal 2: Temporal Worker (sdd-lifecycle)
npm run console    # Terminal 3: Traceability Console (http://localhost:8090)
npm run demo       # Terminal 4: Runs LIB-201 (A->K) + pauses LIB-202 at G1
```

## Deploy to Google Cloud Run
```bash
gcloud run deploy sdd-lifecycle-orchestrator \
  --source . \
  --project aihealthcare-449603 \
  --region us-central1 \
  --allow-unauthenticated \
  --memory 2Gi \
  --cpu 2 \
  --min-instances 1 \
  --max-instances 1 \
  --no-cpu-throttling
```
- Console UI: `https://<service-url>/`
- Official Temporal Web UI: `https://<service-url>/temporal-ui/`
