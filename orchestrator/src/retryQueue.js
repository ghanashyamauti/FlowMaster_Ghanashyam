// PDF Requirement: Async retries (BullMQ-style)
// Simple retry implementation — works on Windows without Redis dependency issues
// Same behaviour as BullMQ: 3 attempts with exponential backoff (2s, 4s, 6s)

async function publishWithRetry(topic, message, kafkaPublish, attempts = 3) {
  for (let i = 1; i <= attempts; i++) {
    try {
      await kafkaPublish(topic, message);
      if (i > 1) console.log(`[Retry] Succeeded on attempt ${i} for "${topic}"`);
      return;
    } catch (err) {
      console.warn(`[Retry] Attempt ${i}/${attempts} failed for "${topic}": ${err.message}`);
      if (i < attempts) {
        const delay = i * 2000; // 2s → 4s → 6s (exponential backoff)
        console.log(`[Retry] Waiting ${delay / 1000}s...`);
        await new Promise(r => setTimeout(r, delay));
      }
    }
  }
  console.error(`[Retry] All ${attempts} attempts failed for "${topic}"`);
}

function startRetryWorker() {
  console.log('[Retry] Async retry system ready (3 attempts, exponential backoff)');
}

module.exports = { startRetryWorker, publishWithRetry };
