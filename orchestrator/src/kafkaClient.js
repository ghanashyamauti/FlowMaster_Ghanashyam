const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'orchestrator',
  brokers: ['localhost:9092'],
  retry: {
    initialRetryTime: 300,
    retries: 8,
  },
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'orchestrator-group' });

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
  console.log(`[Kafka] Published to ${topic}:`, message);
}

async function subscribe(topics, handler) {
  for (const topic of topics) {
    await consumer.subscribe({ topic, fromBeginning: false });
  }
  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const data = JSON.parse(message.value.toString());
      await handler(topic, data);
    },
  });
}

module.exports = { connectKafka, publish, subscribe };
