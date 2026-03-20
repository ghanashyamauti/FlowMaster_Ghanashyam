const { Queue, Worker } = require('bullmq');

// Redis connection for BullMQ
const connection = { host: 'localhost', port: 6379 };

// Queue that holds retry jobs
const retryQueue = new Queue('kafka-retries', { connection });

let publishFn = null;

/**
 * Start the background worker that processes retry jobs.
 * Pass in the Kafka publish function so the worker can use it.
 */
function startRetryWorker(kafkaPublish) {
  publishFn = kafkaPublish;

  const worker = new Worker(
    'kafka-retries',
    async (job) => {
      const { topic, message } = job.data;
      console.log(`[BullMQ] Retrying topic=${topic}, attempt=${job.attemptsMade + 1}`);
      await kafkaPublish(topic, message);
    },
    { connection }
  );

  worker.on('completed', (job) => {
    console.log(`[BullMQ] Job ${job.id} completed successfully`);
  });

  worker.on('failed', (job, err) => {
    console.error(`[BullMQ] Job ${job.id} permanently failed after all retries:`, err.message);
  });

  console.log('[BullMQ] Retry worker started');
  return worker;
}

/**
 * Schedule a Kafka publish with automatic retries.
 * If Kafka is temporarily down, BullMQ will retry 3 times
 * with exponential backoff (2s → 4s → 8s).
 */
async function publishWithRetry(topic, message) {
  await retryQueue.add(
    'publish',
    { topic, message },
    {
      attempts: 3,
      backoff: {
        type: 'exponential',
        delay: 2000,  // 2s first retry, then 4s, then 8s
      },
      removeOnComplete: true,
      removeOnFail: false,  // keep failed jobs for debugging
    }
  );
}

module.exports = { startRetryWorker, publishWithRetry };
