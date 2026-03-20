const { Pool } = require('pg');

const pool = new Pool({
  host: 'localhost',
  database: 'flowmaster',
  user: 'postgres',
  password: 'root',
  port: 5432,
});

async function initDB() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS workflow_events (
      id          SERIAL PRIMARY KEY,
      workflow_id TEXT NOT NULL,
      step        TEXT NOT NULL,
      status      TEXT NOT NULL,
      payload     JSONB,
      created_at  TIMESTAMP DEFAULT NOW()
    )`);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS outbox (
      id         SERIAL PRIMARY KEY,
      topic      TEXT NOT NULL,
      payload    JSONB NOT NULL,
      published  BOOLEAN DEFAULT FALSE,
      created_at TIMESTAMP DEFAULT NOW()
    )`);

  console.log('[DB] Tables ready');
}

async function logEvent(workflowId, step, status, payload = {}) {
  await pool.query(
    `INSERT INTO workflow_events (workflow_id, step, status, payload)
     VALUES ($1, $2, $3, $4)`,
    [workflowId, step, status, JSON.stringify(payload)]
  );
}

async function getWorkflowEvents(workflowId) {
  const r = await pool.query(
    `SELECT * FROM workflow_events WHERE workflow_id=$1 ORDER BY created_at`,
    [workflowId]
  );
  return r.rows;
}

async function isAlreadyProcessed(workflowId, step) {
  const r = await pool.query(
    `SELECT id FROM workflow_events
     WHERE workflow_id=$1 AND step=$2 AND status IN ('success','failed','started') LIMIT 1`,
    [workflowId, step]
  );
  return r.rows.length > 0;
}

async function writeToOutbox(topic, payload) {
  await pool.query(
    `INSERT INTO outbox (topic, payload) VALUES ($1, $2)`,
    [topic, JSON.stringify(payload)]
  );
}

async function processOutbox(publishFn) {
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
}

async function getLastCompletedStep(workflowId) {
  const r = await pool.query(
    `SELECT step FROM workflow_events
     WHERE workflow_id=$1 AND status='success' ORDER BY created_at DESC LIMIT 1`,
    [workflowId]
  );
  return r.rows[0]?.step || null;
}

async function getIncompleteWorkflows() {
  const r = await pool.query(`
    SELECT DISTINCT workflow_id FROM workflow_events
    WHERE workflow_id NOT IN (
      SELECT workflow_id FROM workflow_events
      WHERE status IN ('completed','failed')
    )`);
  return r.rows.map(r => r.workflow_id);
}

module.exports = {
  initDB, logEvent, getWorkflowEvents, isAlreadyProcessed,
  writeToOutbox, processOutbox, getLastCompletedStep, getIncompleteWorkflows,
};
