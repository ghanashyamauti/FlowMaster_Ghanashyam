// PDF Requirement 1: Credit microservice — communicates ONLY via Kafka
// PDF Requirement 3: "deliberately implement a failure scenario"
const { Kafka, logLevel } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'credit-service',
  brokers: ['localhost:9092'],
  logLevel: logLevel.ERROR,
  retry: { initialRetryTime: 1000, retries: 10 },
});

const consumer = kafka.consumer({
  groupId: 'credit-group',
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
  rebalanceTimeout: 60000,
});
const producer = kafka.producer();

// Idempotency — track processed messages in memory
const processed = new Set();

async function main() {
  await producer.connect();
  console.log('[Credit] Producer connected');

  await consumer.connect();
  console.log('[Credit] Consumer connected');

  await consumer.subscribe({ topic: 'start_credit_check', fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const data = JSON.parse(message.value.toString());

      // Idempotency check
      const key = `${topic}:${data.workflowId}`;
      if (processed.has(key)) {
        console.log(`[Credit] Duplicate ignored: ${data.workflowId}`);
        return;
      }
      processed.add(key);

      console.log(`\n[Credit] Checking credit for user: ${data.userData?.userId}`);

      // Simulate credit check processing (~300ms)
      await sleep(300);

      // ─────────────────────────────────────────────────────────────────
      // PDF REQUIREMENT: "deliberately implement a failure scenario"
      // This is set to FALSE to demonstrate rollback / compensation
      // Change to TRUE to test the happy path (workflow completes)
      // ─────────────────────────────────────────────────────────────────
      const success = false;

      await producer.send({
        topic: 'credit_result',
        messages: [{
          value: JSON.stringify({
            workflowId: data.workflowId,
            step:       'credit_check',
            success,
            message:    success ? 'Credit approved' : 'Credit score too low — rejected',
          }),
        }],
      });

      if (success) {
        console.log('[Credit] Result: APPROVED ✔');
      } else {
        console.log('[Credit] Result: REJECTED ✘ — orchestrator will trigger rollback');
      }
    },
  });

  console.log('\n[Credit] Service running and listening...');
  console.log('[Credit] success = false  →  triggers rollback (PDF requirement)');
  console.log('[Credit] Change to true   →  happy path (workflow completes)\n');
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

main().catch(err => {
  console.error('[Credit] Fatal error:', err.message);
  process.exit(1);
});
