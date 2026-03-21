// PDF Requirement 4: State Persistence — log every workflow state to Postgres
// PDF Requirement: Outbox pattern for reliability
// PDF Requirement: Replay from event store for crash recovery
const { Pool } = require('pg');

const pool = new Pool({
  host:     'localhost',
  port:     5432,
  database: 'flowmaster',
  user:     'postgres',
  password: 'root',
});

pool.on('error', (err) => {
  console.error('[DB] Pool error:', err.message);
});

async function initDB() {
  try {
    // Main event log — every state change stored here
    // Used for: status API, crash recovery, state replay
    await pool.query(`
      CREATE TABLE IF NOT EXISTS workflow_events (
        id          SERIAL PRIMARY KEY,
        workflow_id TEXT      NOT NULL,
        step        TEXT      NOT NULL,
        status      TEXT      NOT NULL,
        payload     JSONB,
        created_at  TIMESTAMP DEFAULT NOW()
      )
    `);

    // Outbox table — messages written here BEFORE Kafka publish
    // Guarantees no messages lost even if Kafka is temporarily down
    await pool.query(`
      CREATE TABLE IF NOT EXISTS outbox (
        id         SERIAL PRIMARY KEY,
        topic      TEXT    NOT NULL,
        payload    JSONB   NOT NULL,
        published  BOOLEAN DEFAULT FALSE,
        created_at TIMESTAMP DEFAULT NOW()
      )
    `);

    console.log('[DB] Tables ready (workflow_events, outbox)');
  } catch (err) {
    console.error('[DB] Error:', err.message);
    console.error('[DB] Fix: open pgAdmin and run → CREATE DATABASE flowmaster;');
    process.exit(1);
  }
}

// Log every state change — started, success, failed, compensating, completed
async function logEvent(workflowId, step, status, payload = {}) {
  await pool.query(
    `INSERT INTO workflow_events (workflow_id, step, status, payload)
     VALUES ($1, $2, $3, $4)`,
    [workflowId, step, status, JSON.stringify(payload)]
  );
}

// Get full event history for a workflow — used by GET /workflows/:id
async function getWorkflowEvents(workflowId) {
  const r = await pool.query(
    `SELECT * FROM workflow_events WHERE workflow_id=$1 ORDER BY created_at`,
    [workflowId]
  );
  return r.rows;
}

// PDF Requirement: Idempotency — ignore duplicate Kafka messages
async function isAlreadyProcessed(workflowId, step) {
  const r = await pool.query(
    `SELECT id FROM workflow_events
     WHERE workflow_id=$1 AND step=$2
     AND status IN ('success','failed','started') LIMIT 1`,
    [workflowId, step]
  );
  return r.rows.length > 0;
}

// PDF Requirement: Outbox pattern — write to DB before Kafka
async function writeToOutbox(topic, payload) {
  await pool.query(
    `INSERT INTO outbox (topic, payload) VALUES ($1, $2)`,
    [topic, JSON.stringify(payload)]
  );
}

// Background process reads outbox and publishes unpublished messages to Kafka
async function processOutbox(publishFn) {
  try {
    const r = await pool.query(
      `SELECT * FROM outbox WHERE published=FALSE ORDER BY created_at LIMIT 20`
    );
    for (const row of r.rows) {
      try {
        await publishFn(row.topic, row.payload);
        await pool.query(`UPDATE outbox SET published=TRUE WHERE id=$1`, [row.id]);
      } catch (err) {
        console.error(`[Outbox] Failed id=${row.id}:`, err.message);
      }
    }
  } catch (err) {
    console.error('[Outbox] Error:', err.message);
  }
}

// PDF Requirement: State replay — find last completed step for crash recovery
async function getLastCompletedStep(workflowId) {
  const r = await pool.query(
    `SELECT step FROM workflow_events
     WHERE workflow_id=$1 AND status='success'
     ORDER BY created_at DESC LIMIT 1`,
    [workflowId]
  );
  return r.rows[0]?.step || null;
}

// Find workflows still running when orchestrator crashed
async function getIncompleteWorkflows() {
  const r = await pool.query(`
    SELECT DISTINCT workflow_id FROM workflow_events
    WHERE workflow_id NOT IN (
      SELECT workflow_id FROM workflow_events
      WHERE status IN ('completed','failed')
    )
  `);
  return r.rows.map(r => r.workflow_id);
}

module.exports = {
  initDB,
  logEvent,
  getWorkflowEvents,
  isAlreadyProcessed,
  writeToOutbox,
  processOutbox,
  getLastCompletedStep,
  getIncompleteWorkflows,
};
