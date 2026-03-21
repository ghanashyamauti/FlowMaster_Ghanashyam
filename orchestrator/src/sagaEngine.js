// PDF Requirement 2: Saga Orchestrator Logic
// PDF Requirement 3: Compensation / Rollback
// PDF Requirement 4: State Persistence + Crash Recovery
// PDF Requirement: Sharding, Idempotency, Outbox, Circuit Breaker, Retries

const { publish } = require('./kafkaClient');
const { createBreaker } = require('./circuitBreaker');
const { publishWithRetry } = require('./retryQueue');
const {
  logEvent,
  isAlreadyProcessed,
  writeToOutbox,
  getLastCompletedStep,
} = require('./db');
const metrics = require('./metrics');

// In-memory store of all currently running workflows
// workflowId → { steps, currentStep, completedSteps, userData, status }
const workflows = {};

// Wrap Kafka publish with a circuit breaker (Hystrix-like)
const safePublish = createBreaker(publish, 'kafka');

// PDF Requirement: Shard workflows by ID for horizontal scaling
// If you run 8 orchestrator instances, each handles 1 shard
function getShardId(workflowId) {
  let hash = 0;
  for (let i = 0; i < workflowId.length; i++) {
    hash = (hash + workflowId.charCodeAt(i)) % 8;
  }
  return hash;
}

// ── Start a brand new workflow ────────────────────────────────────────────────
async function startWorkflow(workflowId, steps, userData) {
  const shard = getShardId(workflowId);
  console.log(`\n[Saga] Starting workflow ${workflowId} (shard=${shard})`);

  workflows[workflowId] = {
    steps,
    currentStep:    0,
    completedSteps: [],
    userData,
    status:         'running',
    startedAt:      Date.now(),
  };

  metrics.recordWorkflowStart(workflowId);
  await logEvent(workflowId, 'workflow', 'started', { shard, userData });
  await runNextStep(workflowId);
}

// ── PDF Requirement 4: Resume workflow after crash ────────────────────────────
// Reads Postgres event log and continues from last completed step
async function resumeWorkflow(workflowId, steps, userData) {
  console.log(`[Saga] Resuming workflow ${workflowId} from Postgres log`);

  const lastStep = await getLastCompletedStep(workflowId);
  const lastIdx  = steps.findIndex(s => s.id === lastStep);
  const nextIdx  = lastStep ? lastIdx + 1 : 0;

  if (nextIdx >= steps.length) {
    console.log(`[Saga] Workflow ${workflowId} was already completed`);
    return;
  }

  workflows[workflowId] = {
    steps,
    currentStep:    nextIdx,
    completedSteps: steps.slice(0, nextIdx),
    userData,
    status:         'running',
    startedAt:      Date.now(),
  };

  console.log(`[Saga] Resuming from step: "${steps[nextIdx]?.id}"`);
  await runNextStep(workflowId);
}

// ── Trigger the current step via Kafka ───────────────────────────────────────
async function runNextStep(workflowId) {
  const wf   = workflows[workflowId];
  if (!wf) return;

  const step = wf.steps[wf.currentStep];

  // No more steps — workflow is done
  if (!step) {
    wf.status = 'completed';
    await logEvent(workflowId, 'workflow', 'completed');
    metrics.recordWorkflowComplete(workflowId);
    console.log(`[Saga] ✅ Workflow ${workflowId} COMPLETED`);
    return;
  }

  console.log(`[Saga] Running step: "${step.id}"`);
  await logEvent(workflowId, step.id, 'started');

  const message = {
    workflowId,
    step:     step.id,
    userData: wf.userData,
  };

  // PDF Requirement: Outbox pattern — write to DB first, then Kafka
  await writeToOutbox(step.topic, message);

  // Publish via circuit breaker, fall back to retry queue
  try {
    await safePublish.fire(step.topic, message);
  } catch (err) {
    console.warn(`[Saga] Circuit open — using retry for "${step.topic}"`);
    await publishWithRetry(step.topic, message, publish);
  }
}

// ── Handle result coming back from a service ─────────────────────────────────
async function handleStepResult(workflowId, stepId, success) {
  // PDF Requirement: Idempotency — skip duplicate Kafka messages
  const duplicate = await isAlreadyProcessed(workflowId, stepId);
  if (duplicate) {
    console.log(`[Saga] Duplicate message ignored: workflow=${workflowId} step=${stepId}`);
    return;
  }

  const wf = workflows[workflowId];
  if (!wf) {
    console.warn(`[Saga] Unknown workflow: ${workflowId} (may be from before restart)`);
    return;
  }

  const step = wf.steps[wf.currentStep];

  if (success) {
    console.log(`[Saga] ✔ Step "${stepId}" SUCCEEDED`);
    await logEvent(workflowId, stepId, 'success');
    wf.completedSteps.push(step);
    wf.currentStep++;
    await runNextStep(workflowId);
  } else {
    // PDF Requirement 3: Credit check failed — trigger compensation
    console.log(`[Saga] ✘ Step "${stepId}" FAILED — triggering compensation`);
    await logEvent(workflowId, stepId, 'failed');
    wf.status = 'compensating';
    await compensate(workflowId);
  }
}

// ── PDF Requirement 3: Saga Compensation — rollback in reverse order ──────────
// "If step 3 fails, undo side-effects of steps 1 and 2"
async function compensate(workflowId) {
  const wf = workflows[workflowId];
  if (!wf) return;

  // Rollback in REVERSE order — last completed step first
  const toRollback = [...wf.completedSteps].reverse();
  console.log(`[Saga] Rolling back ${toRollback.length} step(s) for workflow ${workflowId}`);

  for (const step of toRollback) {
    console.log(`[Saga] ↩ Compensating: "${step.id}"`);
    await logEvent(workflowId, step.id, 'compensating');

    const message = {
      workflowId,
      step:     step.id,
      userData: wf.userData,
    };

    await writeToOutbox(step.compensate_topic, message);

    try {
      await safePublish.fire(step.compensate_topic, message);
    } catch (err) {
      await publishWithRetry(step.compensate_topic, message, publish);
    }
  }

  wf.status = 'failed';
  await logEvent(workflowId, 'workflow', 'failed');
  metrics.recordWorkflowFailed(workflowId);
  console.log(`[Saga] ❌ Workflow ${workflowId} ROLLED BACK`);
}

module.exports = { startWorkflow, resumeWorkflow, handleStepResult, workflows };
