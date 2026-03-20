# FlowMaster — Distributed Task Orchestrator

A fault-tolerant Saga orchestrator for KYC workflows built with Node.js, Kafka, PostgreSQL, and Redis.

---

## Architecture

```
User
 │
 ▼ POST /workflows
┌─────────────────────────────────┐
│         Orchestrator            │
│  - Reads kyc.yaml               │
│  - Manages saga state           │
│  - Circuit breaker (opossum)    │
│  - BullMQ retry queue           │
│  - Outbox pattern               │
│  - Crash recovery from Postgres │
└──────────┬──────────────────────┘
           │ Kafka topics
    ┌──────┴──────┐
    ▼             ▼
┌──────────┐  ┌──────────────┐
│Verification│  │Credit Service│
│ Service   │  │              │
└──────────┘  └──────────────┘
           │
           ▼
       PostgreSQL
    (event log / outbox)
           │
       Redis
    (BullMQ retry queue)
```

---

## Saga Flow — Happy Path

```
User → POST /workflows
  └─→ Orchestrator publishes [start_verification] to Kafka
        └─→ Verification Service picks it up
              └─→ Publishes [verification_result: success]
                    └─→ Orchestrator publishes [start_credit_check]
                          └─→ Credit Service picks it up
                                └─→ Publishes [credit_result: success]
                                      └─→ Orchestrator marks workflow COMPLETED
```

## Saga Flow — Failure Path (Compensation / Rollback)

```
User → POST /workflows
  └─→ Orchestrator publishes [start_verification]
        └─→ Verification Service: PASSES
              └─→ Orchestrator publishes [start_credit_check]
                    └─→ Credit Service: FAILS ← deliberately set to fail
                          └─→ Orchestrator detects failure
                                └─→ Publishes [compensate_verification]  ← ROLLBACK
                                      └─→ Verification Service undoes the verification
                                            └─→ Workflow marked as FAILED
```

---

## Prerequisites

Choose ONE of the following setups:

### Option A — Docker (recommended)
- Install Docker Desktop from https://docker.com
- Run: `docker-compose up`

### Option B — Manual install
- Kafka + ZooKeeper running on `localhost:9092`
- PostgreSQL running on `localhost:5432` (database: `flowmaster`, user: `admin`, password: `password`)
- Redis running on `localhost:6379`

---

## How to Run

Open 4 terminal windows.

**Terminal 1 — Infrastructure (if using Docker):**
```bash
docker-compose up
```
Wait ~30 seconds for Kafka and Postgres to fully start.

**Terminal 2 — Orchestrator:**
```bash
cd orchestrator
npm install
npm start
```

**Terminal 3 — Verification Service:**
```bash
cd verification-service
npm install
npm start
```

**Terminal 4 — Credit Service:**
```bash
cd credit-service
npm install
npm start
```

---

## Testing the API

### Start a workflow
```bash
curl -X POST http://localhost:3000/workflows \
  -H "Content-Type: application/json" \
  -d '{"userId": "user_123", "name": "Rahul Sharma"}'
```

Response:
```json
{
  "workflowId": "abc-123-...",
  "status": "started",
  "message": "KYC workflow started for userId=user_123"
}
```

### Check workflow status
```bash
curl http://localhost:3000/workflows/abc-123-...
```

### List all workflows
```bash
curl http://localhost:3000/workflows
```

---

## Failure Recovery Demo

This demonstrates crash recovery (state replay from Postgres):

1. Start a workflow: `curl -X POST http://localhost:3000/workflows -H "Content-Type: application/json" -d '{"userId":"crash_test"}'`
2. Immediately kill the orchestrator: `Ctrl+C` in Terminal 2
3. Restart it: `npm start`
4. The orchestrator reads Postgres and resumes the workflow from the last completed step automatically

---

## Switching to Happy Path

By default, the credit service is set to FAIL (to demonstrate rollback).

To test the full success path, edit `credit-service/index.js`:
```js
// Change this line:
const success = false;
// To:
const success = true;
```
Then restart the credit service.

---

## Key Concepts Implemented

| Concept | Where | What it does |
|---------|-------|-------------|
| Saga pattern | `sagaEngine.js` | Runs steps in order, rolls back on failure |
| YAML parser | `kyc.yaml` + `js-yaml` | Steps defined in config, not hardcoded |
| Kafka messaging | `kafkaClient.js` | All inter-service communication |
| Idempotency | `db.js` isAlreadyProcessed() | Duplicate Kafka messages are safely ignored |
| Circuit breaker | `circuitBreaker.js` | Stops calling unavailable services |
| BullMQ retries | `retryQueue.js` | Auto-retries failed publishes 3 times |
| Outbox pattern | `outbox` DB table | Messages never lost even if Kafka restarts |
| Crash recovery | `index.js` recoverIncompleteWorkflows() | Resumes from Postgres on restart |
| Workflow sharding | `sagaEngine.js` getShardId() | Distributes load across orchestrator instances |
| State persistence | `workflow_events` table | Every step logged to Postgres |

---

## Repo

`FlowMaster_YourName`
