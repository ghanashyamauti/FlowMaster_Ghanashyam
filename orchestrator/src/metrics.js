// PDF Requirement: Prometheus metrics for monitoring
const client = require('prom-client');

// Collect default Node.js metrics (memory, CPU, etc.)
client.collectDefaultMetrics();

// Custom metrics for FlowMaster
const workflowsStarted = new client.Counter({
  name: 'flowmaster_workflows_started_total',
  help: 'Total number of workflows started',
});

const workflowsCompleted = new client.Counter({
  name: 'flowmaster_workflows_completed_total',
  help: 'Total number of workflows completed successfully',
});

const workflowsFailed = new client.Counter({
  name: 'flowmaster_workflows_failed_total',
  help: 'Total number of workflows that failed and were rolled back',
});

const workflowDuration = new client.Histogram({
  name: 'flowmaster_workflow_duration_ms',
  help: 'Workflow end-to-end duration in milliseconds',
  buckets: [100, 200, 300, 500, 1000, 2000, 5000],
});

const stepDuration = new client.Histogram({
  name: 'flowmaster_step_duration_ms',
  help: 'Individual step duration in milliseconds',
  labelNames: ['step'],
  buckets: [50, 100, 200, 300, 500, 1000],
});

// Store workflow start times for duration calculation
const workflowStartTimes = new Map();

function recordWorkflowStart(workflowId) {
  workflowsStarted.inc();
  workflowStartTimes.set(workflowId, Date.now());
}

function recordWorkflowComplete(workflowId) {
  workflowsCompleted.inc();
  const start = workflowStartTimes.get(workflowId);
  if (start) {
    workflowDuration.observe(Date.now() - start);
    workflowStartTimes.delete(workflowId);
  }
}

function recordWorkflowFailed(workflowId) {
  workflowsFailed.inc();
  workflowStartTimes.delete(workflowId);
}

function recordStepDuration(stepName, durationMs) {
  stepDuration.observe({ step: stepName }, durationMs);
}

async function getMetrics() {
  return client.register.metrics();
}

module.exports = {
  recordWorkflowStart,
  recordWorkflowComplete,
  recordWorkflowFailed,
  recordStepDuration,
  getMetrics,
};
