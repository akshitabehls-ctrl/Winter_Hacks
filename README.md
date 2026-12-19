# Blanket Run

**Blanket Run** coordinates winter relief logistics for volunteer groups turning piles of donated blankets and jackets into shelter deliveries. It tracks what each collection point has on hand, what nearby shelters need, and which pickups volunteers have claimed—without losing track of inventory when two volunteers claim the same bundle at once or when a shelter's needs change mid-route.

---

## Architecture

```text
+-------------------------------------------------------+
|  React + Vite + TypeScript Dashboard (AWS Amplify)    |
|  • Polls GET /state every 3s for stock, needs,        |
|    claims, pendingReroute prompts, and StockLedger    |
+---------------------------+---------------------------+
                            | HTTPS (REST)
                            v
+-------------------------------------------------------+
|              Amazon API Gateway (HTTP API)            |
+---------------------------+---------------------------+
                            |
                            v
+-------------------------------------------------------+
|          ApiFunction (AWS Lambda, Python 3.12)        |
|  • Atomic DynamoDB TransactWriteItems                 |
|  • Lazy lease expiry & requestId idempotency          |
|  • Version-guarded delivery, reroute, and return      |
+---------------------------+---------------------------+
                            |
                            v
+-------------------------------------------------------+
|                    Amazon DynamoDB                    |
|  • CollectionPoints  (available/reserved/inTransit/   |
|                       delivered counters)             |
|  • Bundles           (status, version, leaseExpiresAt)|
|  • Shelters          (needed/committed/delivered)     |
|  • Claims            (version, requestId,             |
|                       pendingReroute, cleanup TTL)    |
|  • StockLedger       (append-only audit log)          |
|  • Idempotency       (requestId deduplication + TTL)  |
+---------------------------+---------------------------+
                            | DynamoDB Streams (SheltersTable)
                            v
+-------------------------------------------------------+
|      ReconcileStreamFunction (AWS Lambda, Python)     |
|  • Detects shelter need drops & urgency spikes        |
|  • Writes pendingReroute prompts idempotently         |
+-------------------------------------------------------+
```

---

## How Claims Work (Concurrency, Lazy Lease Expiry, Idempotency)

### 1. Atomic Claiming on Status / Lease Only
Claiming a bundle runs a single DynamoDB `TransactWriteItems` transaction across `BundlesTable`, `CollectionPointsTable`, `SheltersTable`, `ClaimsTable`, `StockLedgerTable`, and `IdempotencyTable`.

* Claims do **not** require a client-supplied `expectedVersion`, so a stale browser screen does not cause false conflicts when a bundle is genuinely available.
* Every write to a `Bundle` or `Claim` increments its monotonic `version`. Delivery (`POST /claims/{id}/deliver`), reroute (`POST /claims/{id}/reroute`), and return-to-hub (`POST /claims/{id}/return`) **require** the current claim `version` in their `ConditionExpression` so a stale screen fails cleanly with `409 Conflict` instead of overwriting a newer route or reroute prompt.
* When two volunteers race for the same bundle, DynamoDB commits one transaction and cancels the other with `TransactionCanceledException`. `DynamoStore` inspects `CancellationReasons`:
  * `ConditionalCheckFailed` maps directly to `ConflictError` -> HTTP `409 Conflict` (with nearby claimable fallback bundles and a `CONFLICT_BLOCKED` ledger entry).
  * Pure `TransactionConflict` (concurrent transactions touching a shared hub or shelter counter) is retried up to a configurable limit (default **5 total attempts** with **10–60 ms** jittered backoff, tunable via `TX_CONFLICT_MAX_ATTEMPTS`, `TX_CONFLICT_BACKOFF_MIN_MS`, `TX_CONFLICT_BACKOFF_MAX_MS`). If retries are exhausted, `DynamoStore` raises `ContentionError` -> HTTP `503 Service Unavailable` with `Retry-After: 1` and a "system is busy" body (shown in the UI as **"Busy, tap again"**)—never falsely presenting it as `409` / "already claimed". Idempotent replays return the original cached result throughout.
* `DynamoStore.snapshot()` uses `ConsistentRead=True` and follows `LastEvaluatedKey` pagination on every table scan so `GET /state` always returns complete, strongly consistent state.

### 2. Why Lazy Lease Expiry Instead of DynamoDB TTL
DynamoDB TTL deletion is asynchronous and can lag minutes to hours, so relying on TTL deletion to unlock abandoned pickups leaves bundles stuck as `CLAIMED` far past their pickup window.

Instead, Blanket Run enforces lease expiry **lazily** in the claim transaction itself:
* While a bundle is `CLAIMED`, it carries an integer `leaseExpiresAt` (epoch seconds).
* The service passes the current epoch time (`:now`) into the transaction—never computed inside the expression—and allows a claim when `status = :avail` or when `status = :claimed AND leaseExpiresAt < :now`.
* If an expired lease is taken over, the **same atomic transaction** marks the old claim `EXPIRED`, swaps the old and new shelters' `committed` counters (keeping `CollectionPoint` `reserved` counters exact), creates the new claim, and writes both `LEASE_EXPIRED` and `CLAIM` entries to `StockLedger`.
* `leaseExpiresAt` is removed as soon as a claim is picked up (`IN_TRANSIT`) or finalized.
* DynamoDB TTL (`ttlEpoch`) is kept **only** for cleaning up old terminal claim records (7-day retention) and idempotency keys (24-hour retention).

### 3. Client Idempotency (`requestId`)
`POST /bundles/{bundleId}/claim`, `/pickup`, `/deliver`, `/reroute`, and `/return` accept a client-generated `requestId`. The `requestId` is stored on the claim and committed atomically to `IdempotencyTable` (`ConditionExpression: attribute_not_exists(requestId)`). Replaying the same `requestId`—even after a network timeout or concurrent retry—returns the original successful response without creating duplicate claims or mutating inventory twice. `MemoryStore` enforces the exact same semantics in-memory.

---

## How Mid-Route Rerouting Works

1. **Detection:** When a shelter reduces its requested blankets/jackets (creating over-committed cargo) or another shelter escalates to `HIGH`/`CRITICAL` urgency with unmet demand, reconciliation runs synchronously on `PATCH /shelters/{shelterId}/needs` and idempotently via the `SheltersTable` DynamoDB Stream (`ReconcileStreamFunction`).
2. **Prompting via Polling:** Reconciliation attaches a `pendingReroute` object (reason, excess counts, and highest-ranked nearby shelter by fit, urgency, and distance) onto affected active claims and increments `claim.version`. The frontend polls `GET /state` every 3 seconds and surfaces the prompt automatically.
3. **Atomic Volunteer Actions:** Both actions are guarded by `claim.version` and `requestId`:
   * **Accept Re-route** (`POST /claims/{claimId}/reroute`) swaps `targetShelterId`, decrements the old shelter's `committed` counters (guarded against going negative), increments the new shelter's `committed` counters, clears `pendingReroute`, and writes `MIDROUTE_REROUTE` to `StockLedger` in **one transaction**.
   * **Return to Hub** (`POST /claims/{claimId}/return`) releases stock from `reserved` or `inTransit` back to `available` at the origin collection point, decrements the shelter's `committed` counters, resets the bundle to `AVAILABLE`, and writes `RETURN_TO_HUB` to `StockLedger` in **one transaction**.

Every state transition writes an append-only `StockLedger` record: `CLAIM`, `CONFLICT_BLOCKED`, `LEASE_EXPIRED`, `MIDROUTE_REROUTE`, `RETURN_TO_HUB`, `DELIVERED` (plus `PILE_SORTED`, `PICKUP_CONFIRMED`, `SHELTER_NEED_UPDATED`, `REROUTE_ALERT_SENT`, and `SYSTEM_SEEDED`).

---

## Repository Layout

```text
├── template.yaml           # AWS SAM template (DynamoDB + Streams + TTL, HTTP API, Lambdas)
├── samconfig.toml          # SAM deploy configuration
├── backend/
│   ├── core/
│   │   ├── models.py       # Domain statuses, ledger event constants, pile parser, haversine
│   │   ├── seed.py         # Seed collection points, bundles, and shelters
│   │   ├── store.py        # MemoryStore and DynamoStore (TransactWriteItems + idempotency)
│   │   └── service.py      # Shared BlanketRunService used by Lambda and FastAPI
│   ├── handlers/
│   │   ├── api.py          # API Gateway HTTP API Lambda handler
│   │   └── streams.py      # DynamoDB Streams shelter-reconciliation Lambda handler
│   ├── local_server.py     # FastAPI local dev server backed by MemoryStore
│   ├── requirements.txt    # Lambda runtime dependencies
│   └── tests/              # pytest suite running against MemoryStore and moto DynamoStore
├── frontend/               # React + Vite + TypeScript dashboard (3-second HTTP polling)
└── scripts/
    └── race_test.py        # Real-AWS concurrent claim race & conservation invariant proof script
```

---

## Local Setup

### Prerequisites
* Python 3.11+
* Node.js 18+ and npm

### 1. Create a Python virtual environment and install dependencies
```bash
python -m venv .venv
# Linux / macOS:
source .venv/bin/activate
# Windows PowerShell:
.venv\Scripts\Activate.ps1

pip install -r backend/requirements.txt fastapi uvicorn pydantic pytest "moto[dynamodb]" httpx
```

### 2. Start the local API server
Set `ADMIN_KEY` if you want to enable admin endpoints (`POST /demo/reset` and `POST /claims/{claimId}/expire`); when unset, those endpoints return `403 Forbidden`:
```bash
ADMIN_KEY=dev-admin-key PYTHONPATH=backend uvicorn local_server:app --reload --port 8000
```
On Windows PowerShell:
```powershell
$env:ADMIN_KEY="dev-admin-key"
$env:PYTHONPATH="backend"
uvicorn local_server:app --reload --port 8000
```

### 3. Start the React + Vite frontend
```bash
cd frontend
npm install
npm run dev
```
Open `http://localhost:5173`. By default the frontend targets `http://127.0.0.1:8000` (override with `VITE_API_URL` in `frontend/.env.local`). For admin buttons (**Reset Demo** and **Release Lease**), either set `VITE_ADMIN_KEY` in `frontend/.env.local` or enter the key when prompted in the browser.

---

## Running Tests

Run the full `pytest` suite (tests both `MemoryStore` and `DynamoStore` via `moto`):
```bash
pytest -v backend/tests
```

Coverage includes:
* Immediate lazy takeover of expired leases (both different-shelter and same-shelter) with exact stock and `LEASE_EXPIRED` ledger verification
* `409 Conflict` with fallback alternatives on unexpired leases
* Idempotent `requestId` replays (sequential and concurrent) across claim, pickup, reroute, return, and deliver
* 24-thread concurrent claim races (on available bundles and expired leases) and 20-thread `moto` DynamoDB concurrency races
* 120-step randomized lifecycle invariant checks (`available + reserved + inTransit + delivered == original total` per collection point, non-negative shelter `committed`)
* Stale-version rejection (`409`) for delivery, reroute, and return
* End-to-end reroute accept, return-to-hub, whole-bundle surplus flagging, urgent-shelter spike reconciliation, and idempotent stream handling

---

## Deploying to AWS

### 1. Deploy backend with AWS SAM
`template.yaml` defines a required `NoEcho` parameter `AdminKey` (with no default committed to the repository) that populates the `ADMIN_KEY` environment variable used to authorize `POST /demo/reset` and `POST /claims/{claimId}/expire` via the `X-Admin-Key` header.

```bash
sam validate
sam build
sam deploy --guided
```
When prompted by `sam deploy --guided`, supply a strong secret for `AdminKey` (do **not** commit it to `samconfig.toml`). Record the `HttpApiUrl` output from the CloudFormation stack (for example `https://<api-id>.execute-api.<region>.amazonaws.com/prod`).

### 2. Seed initial data (admin-protected)
```bash
curl -X POST \
  -H "X-Admin-Key: <your-admin-key>" \
  "https://<api-id>.execute-api.<region>.amazonaws.com/prod/demo/reset"
```

### 3. Build and deploy frontend (AWS Amplify)
Create `frontend/.env.production` (ignored by git):
```env
VITE_API_URL=https://<api-id>.execute-api.<region>.amazonaws.com/prod
# Optional: leave unset to prompt in the browser only when clicking admin actions
# VITE_ADMIN_KEY=<your-admin-key>
```
Build locally to verify:
```bash
cd frontend
npm install
npm run build
```
Deploy `frontend/` via **AWS Amplify Hosting** (set `VITE_API_URL` in Amplify Environment Variables and configure the app root as `frontend` with build output `dist`).

---

## Real-AWS Concurrency Race Proof (`scripts/race_test.py`)

`scripts/race_test.py` uses only the Python standard library and supports two contention scenarios:

1. **`--mode same-bundle` (default):** Picks one `AVAILABLE` bundle and fires `N` (default `10`) synchronized concurrent claims as distinct volunteers with unique `requestId`s. Expects exactly `1` winner (`200`) and `N - 1` expected losers (`409`); any non-`409` loser (`5xx`, `503`, timeout, network error, or other status) is printed with its response body and causes a non-zero exit.
2. **`--mode spread`:** Picks up to `N` `AVAILABLE` bundles belonging to the **same** collection point (using as many as exist at that hub if fewer than `N` are available) and fires one concurrent claim per bundle as different volunteers. Expects **every** claim to succeed (`200`). Any `409` is flagged as `FALSE_CONFLICT` with the bundle ID and response body, any other non-`200` (including `503`) is reported as a failure, and the script exits non-zero.

Both modes re-fetch `/state` afterwards and assert the conservation invariant (`available + reserved + inTransit + delivered == pre-race total` for every collection point) and exact stock/shelter deltas.

```bash
# Same-bundle race (default)
python scripts/race_test.py https://<api-id>.execute-api.<region>.amazonaws.com/prod

# Spread race across distinct bundles at one hub (surfaces false conflicts / hot-counter contention)
python scripts/race_test.py https://<api-id>.execute-api.<region>.amazonaws.com/prod --mode spread -n 5
```
Optional flags (including `--reset` with `--admin-key` or `BLANKET_RUN_ADMIN_KEY` to reset demo data first):
```bash
python scripts/race_test.py https://<api-id>.execute-api.<region>.amazonaws.com/prod \
  --mode same-bundle \
  --concurrency 15 \
  --bundle-id B-101 \
  --shelter-id SH-HOPE \
  --reset \
  --admin-key "<your-admin-key>"
```
Or pass the endpoint and admin key via environment variables:
```bash
export BLANKET_RUN_API_URL=https://<api-id>.execute-api.<region>.amazonaws.com/prod
export BLANKET_RUN_ADMIN_KEY="<your-admin-key>"
python scripts/race_test.py --mode spread --reset
```

---

## Known Limits

* **Whole-bundle claiming (no partial splitting):** Volunteers claim an entire sorted bundle as one atomic unit. If a bundle's blanket or jacket count exceeds the target shelter's remaining need, the claim still succeeds, flags `hasSurplus` (`surplusBlankets` / `surplusJackets`) on the claim and UI, and surfaces a reroute or return-to-hub suggestion rather than splitting the physical bundle in the database.
* **No real volunteer authentication or RBAC:** Admin endpoints (`POST /demo/reset` and `POST /claims/{claimId}/expire`) require the `X-Admin-Key` header matching `ADMIN_KEY`, but volunteer identity on claim/route actions is still client-supplied for hackathon demo ergonomics. Production deployment would require real identity verification (e.g., JWT authorizers) and role-based access control between volunteers, shelter admins, and coordinators.
* **Single hot inventory counter per collection point:** All bundles at a single collection point share **one** inventory counter item in `CollectionPointsTable`, and every claim, pickup, return, or delivery updates that item inside `TransactWriteItems`. As a result, concurrent claims on **different** bundles at the same hub can contend in DynamoDB (`TransactionConflict`). To absorb short bursts, `DynamoStore` retries pure `TransactionConflict` cancellations up to 5 attempts with 10–60 ms jittered backoff; if contention persists past all attempts, the API raises `ContentionError` and returns `503 Service Unavailable` with `Retry-After: 1` (shown in the UI as *"Busy, tap again"*) rather than misreporting a `409` "already claimed" error. **Tradeoff:** keeping one counter item per hub gives exact, synchronous conservation (`available + reserved + inTransit + delivered`) in a single transaction with zero eventual drift, at the cost of bounded concurrent write throughput per hub; scaling beyond bursty volunteer traffic would require sharded counters or deriving hub totals asynchronously from bundle states.
* **Polling instead of push:** The frontend polls `GET /state` every 3 seconds rather than maintaining persistent WebSocket connections. This keeps the serverless stack simple and reliable at the cost of up to ~3 seconds of update latency and periodic full-table scans on demo-sized datasets (which would need pagination/GSIs at larger scale).
