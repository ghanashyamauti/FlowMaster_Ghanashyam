const { publish } = require('./kafkaClient');
const { createBreaker } = require('./circuitBreaker');
const { publishWithRetry } = require('./retryQueue');
const {
  logEvent,
  isAlreadyProcessed,
  writeToOutbox,
  getLastCompletedStep,
  getWorkflowEvents,
} = require('./db');

// In-memory map of running workflows
// workflowId → { steps, currentStep, completedSteps, userData, status }
const workflows = {};

// Wrap Kafka publish in a circuit breaker
const safePublish = createBreaker(publish, 'kafka');

// ─── Shard helper (Scale requirement from PDF) ────────────────────────────────
// Workflows are sharded by ID so multiple orchestrator instances
// can each handle a subset of workflows without conflict
function getShardId(workflowId) {
  let hash = 0;
  for (let i = 0; i < workflowId.length; i++) {
    hash = (hash + workflowId.charCodeAt(i)) % 8;
  }
  return hash;
}

// ─── Start a brand new workflow ───────────────────────────────────────────────
async function startWorkflow(workflowId, steps, userData) {
  const shard = getShardId(workflowId);
  console.log(`\n[Saga] Starting workflow ${workflowId} (shard=${shard})`);

  workflows[workflowId] = {
    steps,
    currentStep: 0,
    completedSteps: [],
    userData,
    status: 'running',
  };

  await logEvent(workflowId, 'workflow', 'started', { shard, userData });
  await runNextStep(workflowId);
}

// ─── Resume a workflow after orchestrator crash ───────────────────────────────
async function resumeWorkflow(workflowId, steps, userData) {
  console.log(`[Saga] Resuming workflow ${workflowId} from Postgres log`);

  const lastStep = await getLastCompletedStep(workflowId);
  const lastStepIndex = steps.findIndex(s => s.id === lastStep);
  const nextStepIndex = lastStepIndex + 1;

  if (nextStepIndex >= steps.length) {
    console.log(`[Saga] Workflow ${workflowId} was already completed`);
    return;
  }

  // Rebuild completed steps list from DB
  const completedSteps = steps.slice(0, nextStepIndex);

  workflows[workflowId] = {
    steps,
    currentStep: nextStepIndex,
    completedSteps,
    userData,
    status: 'running',
  };

  console.log(`[Saga] Resuming from step index ${nextStepIndex} (after ${lastStep})`);
  await runNextStep(workflowId);
}

// ─── Trigger the current step ─────────────────────────────────────────────────
async function runNextStep(workflowId) {
  const wf = workflows[workflowId];
  if (!wf) return;

  const step = wf.steps[wf.currentStep];

  // No more steps — workflow finished
  if (!step) {
    wf.status = 'completed';
    await logEvent(workflowId, 'workflow', 'completed');
    console.log(`[Saga] Workflow ${workflowId} COMPLETED successfully`);
    return;
  }

  console.log(`[Saga] Running step: ${step.id}`);
  await logEvent(workflowId, step.id, 'started');

  const message = {
    workflowId,
    step: step.id,
    userData: wf.userData,
  };

  // Write to outbox FIRST (reliability), then publish via circuit breaker
  await writeToOutbox(step.topic, message);

  try {
    await safePublish.fire(step.topic, message);
  } catch (err) {
    // Circuit breaker is open or Kafka is down
    // Outbox processor will retry sending this automatically
    console.warn(`[Saga] Circuit breaker blocked ${step.topic} — outbox will retry`);
    await publishWithRetry(step.topic, message);
  }
}

// ─── Handle result from a service (success or failure) ───────────────────────
async function handleStepResult(workflowId, stepId, success) {
  // IDEMPOTENCY: ignore duplicate Kafka messages
  const alreadyHandled = await isAlreadyProcessed(workflowId, stepId);
  if (alreadyHandled) {
    console.log(`[Saga] Duplicate message ignored: workflow=${workflowId} step=${stepId}`);
    return;
  }

  const wf = workflows[workflowId];
  if (!wf) {
    console.warn(`[Saga] Unknown workflow ${workflowId} — may have been lost on restart`);
    return;
  }

  const step = wf.steps[wf.currentStep];

  if (success) {
    console.log(`[Saga] Step ${stepId} SUCCEEDED`);
    await logEvent(workflowId, stepId, 'success');
    wf.completedSteps.push(step);
    wf.currentStep++;
    await runNextStep(workflowId);  // move to next step
  } else {
    console.log(`[Saga] Step ${stepId} FAILED — triggering compensation`);
    await logEvent(workflowId, stepId, 'failed');
    wf.status = 'compensating';
    await compensate(workflowId);
  }
}

// ─── Saga compensation: rollback all completed steps in reverse ───────────────
async function compensate(workflowId) {
  const wf = workflows[workflowId];
  if (!wf) return;

  // Rollback in REVERSE order (last completed first)
  const stepsToRollback = [...wf.completedSteps].reverse();

  console.log(`[Saga] Compensating ${stepsToRollback.length} step(s) for workflow ${workflowId}`);

  for (const step of stepsToRollback) {
    console.log(`[Saga] Compensating step: ${step.id}`);
    await logEvent(workflowId, step.id, 'compensating');

    const message = {
      workflowId,
      step: step.id,
      userData: wf.userData,
    };

    await writeToOutbox(step.compensate_topic, message);

    try {
      await safePublish.fire(step.compensate_topic, message);
    } catch (err) {
      await publishWithRetry(step.compensate_topic, message);
    }
  }

  wf.status = 'failed';
  await logEvent(workflowId, 'workflow', 'failed');
  console.log(`[Saga] Workflow ${workflowId} ROLLED BACK`);
}

module.exports = { startWorkflow, resumeWorkflow, handleStepResult, workflows };
