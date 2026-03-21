// PDF Requirement: Hystrix-like circuit breakers
// Prevents cascading failures when a downstream service is unreachable
// Uses opossum library — the Node.js equivalent of Netflix Hystrix
const CircuitBreaker = require('opossum');

function createBreaker(fn, name) {
  const breaker = new CircuitBreaker(fn, {
    timeout: 10000,                 // fail if takes longer than 10s
    errorThresholdPercentage: 50,   // open if 50%+ calls fail
    resetTimeout: 15000,            // retry after 15s
    volumeThreshold: 3,             // need 3+ calls before tripping
  });

  // CLOSED  = normal, calls go through
  // OPEN    = too many failures, calls blocked for resetTimeout ms
  // HALF-OPEN = one test call allowed to check recovery
  breaker.on('open',     () => console.log(`[Circuit:${name}] OPEN — blocking calls 15s`));
  breaker.on('halfOpen', () => console.log(`[Circuit:${name}] HALF-OPEN — testing`));
  breaker.on('close',    () => console.log(`[Circuit:${name}] CLOSED — recovered`));

  breaker.fallback((topic) => {
    console.error(`[Circuit:${name}] Fallback — cannot publish to "${topic}"`);
    return null;
  });

  return breaker;
}

module.exports = { createBreaker };
