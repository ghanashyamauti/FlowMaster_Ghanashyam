// PDF Requirement 1 & 6: Services communicate ONLY via Kafka — no direct HTTP
const { Kafka, logLevel } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'orchestrator',
  brokers: ['localhost:9092'],
  logLevel: logLevel.ERROR,
  retry: {
    initialRetryTime: 1000,
    retries: 10,
  },
});

const producer = kafka.producer();
const consumer = kafka.consumer({
  groupId: 'orchestrator-group',
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
  rebalanceTimeout: 60000,
});

async function connectKafka() {
  await producer.connect();
  await consumer.connect();
  console.log('[Kafka] Connected');
}

async function publish(topic, message) {
  await producer.send({
    topic,
    messages: [{ value: JSON.stringify(message) }],
  });
  console.log(`[Kafka] Published → "${topic}"`);
}

async function subscribe(topics, handler) {
  for (const topic of topics) {
    await consumer.subscribe({ topic, fromBeginning: false });
  }
  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      try {
        const data = JSON.parse(message.value.toString());
        await handler(topic, data);
      } catch (err) {
        console.error('[Kafka] Message error:', err.message);
      }
    },
  });
  console.log('[Kafka] Listening on:', topics);
}

module.exports = { connectKafka, publish, subscribe };
