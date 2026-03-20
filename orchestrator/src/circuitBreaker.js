const CircuitBreaker = require('opossum');

/**
 * Circuit Breaker (Hystrix-like pattern from the PDF)
 *
 * CLOSED  = normal, calls go through
 * OPEN    = too many failures, calls are blocked for resetTimeout ms
 * HALF-OPEN = testing: one call allowed through to see if service recovered
 */
function createBreaker(fn, name) {
  const options = {
    timeout: 5000,                  // fail if fn takes longer than 5s
    errorThresholdPercentage: 50,   // open if 50%+ of calls fail
    resetTimeout: 15000,            // wait 15s before trying again
    volumeThreshold: 3,             // need at least 3 calls before tripping
  };

  const breaker = new CircuitBreaker(fn, options);

  breaker.on('open',     () => console.log(`[Circuit:${name}] OPEN — blocking calls for 15s`));
  breaker.on('halfOpen', () => console.log(`[Circuit:${name}] HALF-OPEN — testing recovery`));
  breaker.on('close',    () => console.log(`[Circuit:${name}] CLOSED — service recovered`));
  breaker.on('fallback', () => console.log(`[Circuit:${name}] Fallback triggered`));

  // Fallback: log the failure instead of crashing
  breaker.fallback((topic, message) => {
    console.error(`[Circuit:${name}] Could not publish to ${topic} — service unavailable`);
    return null;
  });

  return breaker;
}

module.exports = { createBreaker };
