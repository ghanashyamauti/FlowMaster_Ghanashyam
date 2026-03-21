// PDF Requirement 1: Verification microservice — communicates ONLY via Kafka
// PDF Requirement 3: Handles compensate_verification for rollback
const { Kafka, logLevel } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'verification-service',
  brokers: ['localhost:9092'],
  logLevel: logLevel.ERROR,
  retry: { initialRetryTime: 1000, retries: 10 },
});

const consumer = kafka.consumer({
  groupId: 'verification-group',
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
  rebalanceTimeout: 60000,
});
const producer = kafka.producer();

// Idempotency — track processed messages in memory
const processed = new Set();

async function main() {
  await producer.connect();
  console.log('[Verification] Producer connected');

  await consumer.connect();
  console.log('[Verification] Consumer connected');

  // Subscribe to BOTH work topic and compensation topic
  await consumer.subscribe({ topic: 'start_verification',      fromBeginning: false });
  await consumer.subscribe({ topic: 'compensate_verification', fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const data = JSON.parse(message.value.toString());

      // Idempotency check — ignore duplicate messages
      const key = `${topic}:${data.workflowId}`;
      if (processed.has(key)) {
        console.log(`[Verification] Duplicate ignored: ${data.workflowId}`);
        return;
      }
      processed.add(key);

      // ── Handle: verify user ID ──────────────────────────────────────────
      if (topic === 'start_verification') {
        console.log(`\n[Verification] Verifying ID for user: ${data.userData?.userId}`);

        // Simulate verification processing time (~200ms)
        await sleep(200);

        // Always passes in demo — in real system: call govt API, check DB
        const success = true;

        // Send result back to orchestrator via Kafka
        await producer.send({
          topic: 'verification_result',
          messages: [{
            value: JSON.stringify({
              workflowId: data.workflowId,
              step:       'verify_id',
              success,
              message:    'ID verified successfully',
            }),
          }],
        });

        console.log(`[Verification] Result sent: ${success ? 'PASSED ✔' : 'FAILED ✘'}`);
      }

      // ── Handle: compensation / rollback ─────────────────────────────────
      // PDF Requirement 3: "undo or flag the previous successful step"
      if (topic === 'compensate_verification') {
        console.log(`\n[Verification] ↩ ROLLBACK for workflow: ${data.workflowId}`);
        console.log(`[Verification] Undoing ID verification for: ${data.userData?.userId}`);
        // In real system: delete verification record from DB
        // mark user status as "unverified" in your database
        console.log(`[Verification] Rollback complete ✔`);
      }
    },
  });

  console.log('\n[Verification] Service running and listening...\n');
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

main().catch(err => {
  console.error('[Verification] Fatal error:', err.message);
  process.exit(1);
});
