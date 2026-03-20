const express = require('express');
const yaml    = require('js-yaml');
const fs      = require('fs');
const { v4: uuidv4 } = require('uuid');

const { connectKafka, subscribe, publish } = require('./src/kafkaClient');
const { initDB, getWorkflowEvents, processOutbox, getIncompleteWorkflows } = require('./src/db');
const { startWorkflow, resumeWorkflow, handleStepResult, workflows } = require('./src/sagaEngine');
const { startRetryWorker } = require('./src/retryQueue');

const app = express();
app.use(express.json());

// ─── Load workflow definition from YAML ──────────────────────────────────────
const workflowDef = yaml.load(
  fs.readFileSync('./workflows/kyc.yaml', 'utf8')
);
console.log(`[App] Loaded workflow: "${workflowDef.name}" with ${workflowDef.steps.length} steps`);

// ─── API: Start a new workflow ────────────────────────────────────────────────
// POST /workflows
// Body: { "userId": "user_123", "name": "Rahul" }
app.post('/workflows', async (req, res) => {
  try {
    const workflowId = uuidv4();
    const userData   = req.body;

    if (!userData.userId) {
      return res.status(400).json({ error: 'userId is required in request body' });
    }

    await startWorkflow(workflowId, workflowDef.steps, userData);

    res.status(201).json({
      workflowId,
      status: 'started',
      message: `KYC workflow started for userId=${userData.userId}`,
    });
  } catch (err) {
    console.error('[API] POST /workflows error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ─── API: Get workflow status ─────────────────────────────────────────────────
// GET /workflows/:id
app.get('/workflows/:id', async (req, res) => {
  try {
    const { id } = req.params;
    const events  = await getWorkflowEvents(id);
    const wf      = workflows[id];

    if (events.length === 0) {
      return res.status(404).json({ error: 'Workflow not found' });
    }

    res.json({
      workflowId: id,
      status:     wf?.status || events[events.length - 1]?.status || 'unknown',
      totalSteps: workflowDef.steps.length,
      events,
    });
  } catch (err) {
    console.error('[API] GET /workflows/:id error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ─── API: List all workflows (bonus helper) ───────────────────────────────────
app.get('/workflows', async (req, res) => {
  const all = Object.entries(workflows).map(([id, wf]) => ({
    workflowId: id,
    status: wf.status,
    currentStep: workflowDef.steps[wf.currentStep]?.id || 'done',
  }));
  res.json(all);
});

// ─── Crash Recovery ───────────────────────────────────────────────────────────
// On startup, find workflows that were running before the crash and resume them
async function recoverIncompleteWorkflows() {
  const incompleteIds = await getIncompleteWorkflows();

  if (incompleteIds.length === 0) {
    console.log('[Recovery] No incomplete workflows found');
    return;
  }

  console.log(`[Recovery] Found ${incompleteIds.length} incomplete workflow(s) — resuming...`);

  for (const workflowId of incompleteIds) {
    // We need the original userData — read it from the first event in the log
    const events   = await getWorkflowEvents(workflowId);
    const firstEvt = events.find(e => e.step === 'workflow' && e.status === 'started');
    const userData = firstEvt?.payload?.userData || {};

    await resumeWorkflow(workflowId, workflowDef.steps, userData);
  }
}

// ─── Main startup ─────────────────────────────────────────────────────────────
async function main() {
  // 1. Init database tables
  await initDB();

  // 2. Connect to Kafka
  await connectKafka();

  // 3. Start BullMQ retry worker (needs Redis)
  startRetryWorker(publish);

  // 4. Start outbox processor — runs every 5 seconds
  //    Sends any messages that were saved to DB but not yet published to Kafka
  setInterval(() => processOutbox(publish), 5000);

  // 5. Listen for results from verification and credit services
  const resultTopics = workflowDef.steps.map(s => s.result_topic);
  console.log('[App] Subscribing to result topics:', resultTopics);

  await subscribe(resultTopics, async (topic, data) => {
    console.log(`\n[App] Received on ${topic}:`, data);
    await handleStepResult(data.workflowId, data.step, data.success);
  });

  // 6. Recover any workflows that were running before a crash
  await recoverIncompleteWorkflows();

  // 7. Start HTTP server
  app.listen(3000, () => {
    console.log('\n[App] Orchestrator running on http://localhost:3000');
    console.log('[App] POST /workflows        — start a new workflow');
    console.log('[App] GET  /workflows/:id    — check workflow status');
    console.log('[App] GET  /workflows        — list all workflows\n');
  });
}

main().catch(err => {
  console.error('[App] Fatal startup error:', err);
  process.exit(1);
});
