const { Kafka } = require('kafkajs');

const kafka    = new Kafka({ clientId: 'credit-service', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'credit-group' });
const producer = kafka.producer();

// Idempotency set
const processed = new Set();

async function main() {
  await producer.connect();
  await consumer.connect();

  await consumer.subscribe({ topic: 'start_credit_check', fromBeginning: false });

  console.log('[Credit] Service running and listening...');
  console.log('[Credit] NOTE: Credit check is set to FAIL to demo rollback');
  console.log('[Credit] Change `success = false` to `true` to test happy path\n');

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const data = JSON.parse(message.value.toString());

      // ── IDEMPOTENCY CHECK ──────────────────────────────────────────────────
      const key = `${topic}:${data.workflowId}`;
      if (processed.has(key)) {
        console.log(`[Credit] Duplicate message ignored for ${data.workflowId}`);
        return;
      }
      processed.add(key);

      // ── HANDLE: Check credit score ─────────────────────────────────────────
      console.log(`\n[Credit] Checking credit for workflow ${data.workflowId}`);
      console.log(`[Credit] User:`, data.userData);

      // Simulate processing delay
      await sleep(300);

      // ⚠️  DELIBERATELY SET TO FALSE to demonstrate the rollback / compensation flow
      // This is what the PDF specifically asks for:
      // "You must deliberately implement a failure scenario"
      // Change to `true` to test the happy (success) path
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

      console.log(`[Credit] Result sent: ${success ? 'APPROVED' : 'REJECTED — rollback will trigger'}`);
    },
  });
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

main().catch(err => {
  console.error('[Credit] Fatal error:', err);
  process.exit(1);
});
