const { Kafka } = require('kafkajs');

const kafka    = new Kafka({ clientId: 'verification-service', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'verification-group' });
const producer = kafka.producer();

// Simulate a database of processed workflows for idempotency
const processed = new Set();

async function main() {
  await producer.connect();
  await consumer.connect();

  // Subscribe to both the work topic AND the compensation topic
  await consumer.subscribe({ topic: 'start_verification',    fromBeginning: false });
  await consumer.subscribe({ topic: 'compensate_verification', fromBeginning: false });

  console.log('[Verification] Service running and listening...');

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const data = JSON.parse(message.value.toString());

      // ── IDEMPOTENCY CHECK ──────────────────────────────────────────────────
      const key = `${topic}:${data.workflowId}`;
      if (processed.has(key)) {
        console.log(`[Verification] Duplicate message ignored for ${data.workflowId}`);
        return;
      }
      processed.add(key);

      // ── HANDLE: Verify user ID ─────────────────────────────────────────────
      if (topic === 'start_verification') {
        console.log(`\n[Verification] Verifying ID for workflow ${data.workflowId}`);
        console.log(`[Verification] User:`, data.userData);

        // Simulate verification logic — always passes in this demo
        // In a real system: call a government API, check a database, etc.
        const success = true;

        // Small delay to simulate real processing time
        await sleep(200);

        // Send result back to orchestrator via Kafka
        await producer.send({
          topic: 'verification_result',
          messages: [{
            value: JSON.stringify({
              workflowId: data.workflowId,
              step:       'verify_id',
              success,
              message:    success ? 'ID verified successfully' : 'ID verification failed',
            }),
          }],
        });

        console.log(`[Verification] Result sent: ${success ? 'PASSED' : 'FAILED'}`);
      }

      // ── HANDLE: Compensation (rollback) ────────────────────────────────────
      // Orchestrator sends this if a LATER step (credit check) fails
      if (topic === 'compensate_verification') {
        console.log(`\n[Verification] ROLLBACK received for workflow ${data.workflowId}`);

        // In a real system: mark the user as un-verified, delete records, etc.
        console.log(`[Verification] Rolling back ID verification for user:`, data.userData?.userId);
        console.log(`[Verification] Rollback complete`);
      }
    },
  });
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

main().catch(err => {
  console.error('[Verification] Fatal error:', err);
  process.exit(1);
});
