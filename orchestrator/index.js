// PDF Requirement 1: Node.js/Express orchestrator microservice
// PDF Requirement 7: /workflows API endpoints
// PDF Requirement 4: Crash recovery on startup
// PDF Requirement: Outbox processor, Prometheus metrics endpoint

const express = require('express');
const yaml    = require('js-yaml');
const fs      = require('fs');
const { v4: uuidv4 } = require('uuid');

const { connectKafka, subscribe, publish } = require('./src/kafkaClient');
const {
  initDB,
  getWorkflowEvents,
  processOutbox,
  getIncompleteWorkflows,
} = require('./src/db');
const {
  startWorkflow,
  resumeWorkflow,
  handleStepResult,
  workflows,
} = require('./src/sagaEngine');
const { startRetryWorker } = require('./src/retryQueue');
const metrics = require('./src/metrics');

const app = express();
app.use(express.json());

// PDF Requirement 5: Read YAML workflow definition on startup
const workflowDef = yaml.load(
  fs.readFileSync('./workflows/kyc.yaml', 'utf8')
);
console.log(`[App] Loaded workflow: "${workflowDef.name}" with ${workflowDef.steps.length} steps`);

// ── PDF Requirement 7: POST /workflows — submit a new workflow ────────────────
app.post('/workflows', async (req, res) => {
  try {
    if (!req.body.userId) {
      return res.status(400).json({ error: 'userId is required in request body' });
    }

    const workflowId = uuidv4();
    const startTime  = Date.now();

    await startWorkflow(workflowId, workflowDef.steps, req.body);

    console.log(`[App] Workflow started in ${Date.now() - startTime}ms`);

    res.status(201).json({
      workflowId,
      status:  'started',
      message: `KYC workflow started for userId=${req.body.userId}`,
    });
  } catch (err) {
    console.error('[API] POST /workflows error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ── PDF Requirement 7: GET /workflows/:id — query current status ──────────────
app.get('/workflows/:id', async (req, res) => {
  try {
    const events = await getWorkflowEvents(req.params.id);
    if (!events.length) {
      return res.status(404).json({ error: 'Workflow not found' });
    }

    const wf = workflows[req.params.id];

    res.json({
      workflowId: req.params.id,
      status:     wf?.status || events[events.length - 1]?.status || 'unknown',
      totalSteps: workflowDef.steps.length,
      events:     events.map(e => ({
        step:      e.step,
        status:    e.status,
        timestamp: e.created_at,
      })),
    });
  } catch (err) {
    console.error('[API] GET /workflows/:id error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// ── GET /workflows — list all active workflows ────────────────────────────────
app.get('/workflows', (req, res) => {
  const all = Object.entries(workflows).map(([id, wf]) => ({
    workflowId:  id,
    status:      wf.status,
    currentStep: workflowDef.steps[wf.currentStep]?.id || 'done',
  }));
  res.json(all);
});

// ── PDF Requirement: Prometheus metrics endpoint ──────────────────────────────
app.get('/metrics', async (req, res) => {
  try {
    res.set('Content-Type', 'text/plain');
    res.send(await metrics.getMetrics());
  } catch (err) {
    res.status(500).send(err.message);
  }
});

// ── PDF Requirement 4: Crash recovery — resume from Postgres on startup ───────
async function recoverIncompleteWorkflows() {
  const ids = await getIncompleteWorkflows();

  if (!ids.length) {
    console.log('[Recovery] No incomplete workflows found');
    return;
  }

  console.log(`[Recovery] Found ${ids.length} incomplete workflow(s) — resuming...`);

  for (const id of ids) {
    const events   = await getWorkflowEvents(id);
    const first    = events.find(e => e.step === 'workflow' && e.status === 'started');
    const userData = first?.payload?.userData || {};
    await resumeWorkflow(id, workflowDef.steps, userData);
  }
}

// ── Main startup sequence ─────────────────────────────────────────────────────
async function main() {
  // 1. Connect to local PostgreSQL and create tables
  await initDB();

  // 2. Connect to Kafka
  await connectKafka();

  // 3. Start retry system
  startRetryWorker();

  // 4. Outbox processor — runs every 5 seconds
  //    Sends any DB-saved messages that Kafka hasn't received yet
  setInterval(() => processOutbox(publish), 5000);

  // 5. Subscribe to result topics from all services
  const resultTopics = workflowDef.steps.map(s => s.result_topic);
  await subscribe(resultTopics, async (topic, data) => {
    console.log(`\n[App] Received on "${topic}":`, JSON.stringify(data));
    await handleStepResult(data.workflowId, data.step, data.success);
  });

  // 6. Recover any workflows interrupted by a previous crash
  await recoverIncompleteWorkflows();

  // 7. Start HTTP server
  app.listen(3000, () => {
    console.log('\n========================================');
    console.log('  Orchestrator running on port 3000');
    console.log('========================================');
    console.log('  POST /workflows       start workflow');
    console.log('  GET  /workflows/:id   check status');
    console.log('  GET  /workflows       list all');
    console.log('  GET  /metrics         Prometheus');
    console.log('========================================\n');
  });
}

main().catch(err => {
  console.error('[App] Fatal startup error:', err.message);
  process.exit(1);
});
