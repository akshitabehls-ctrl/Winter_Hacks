# Blanket Run — WinterHacks 2026

> **Hackathon:** Winter Hacks (Event 03 of the Bharat Builds Tour — WeMakeDevs × AWS Builder Center, Dec 17–20, 2026)  
> **Problem:** Help a volunteer group turn a pile of donated blankets and jackets into useful deliveries. Show what each collection point has, what nearby shelters have asked for, and which pickups volunteers have claimed.  
> **The Hard Part:** Keeping stock accurate when two volunteers claim the same bundle or a shelter's needs change mid-route.

---

## 1. WinterHacks Context & Winning Strategy

### Event & Submission Essentials
* **Format & Timeline:** Online student hackathon (Dec 17–20, 2026), solo or teams of 1–4 university students in India (18+).
* **Prizes & Perks:** ₹10 Lakh total in AWS credits across the top 8 projects (`$3,000` for 1st; `$7,000` split across 2nd–8th), plus **Amazon fast-track interviews** for the top 10 students from winning projects.
* **Mandatory Verification:** All team members need a **WeMakeDevs** account and an **AWS Builder Center** profile with **SheerID student verification**.
* **Required Submission Artifacts:**
  1. **Public GitHub Repo** built from scratch during the hackathon window, with setup instructions and AWS integration documented in `README.md`.
  2. **Demo Video (< 3 minutes)** on YouTube (public or unlisted, verified in an incognito browser). *Features not demonstrated on video are generally not counted.*
  3. **Official Submission Write-up** explaining problem, solution, and AWS usage.
* **Track Alignment:** Target **Ship It** (live deployed URL on AWS where cloud architecture counts) + **Best UI** (clean, intuitive UX), and optionally incorporate an AWS open-source tool (**SAM**, **Strands**, **Cedar**) aligned with **Build It**.

### What Judges Look For (Across Bharat Builds Tour)
Judges (engineers, founders, and developer advocates from Amazon, Netflix, Adobe, Meta, Uber, etc.) consistently reward:
1. **Concrete, high-empathy real-world pain point** with clear users rather than generic CRUD or AI wrappers.
2. **Real systems complexity hidden behind a clean UI** — handling failure modes, concurrency, and state consistency rather than happy-path mockups.
3. **Genuine AWS architectural fit** — AWS services solving the core bottleneck of the problem.
4. **End-to-end demo completeness** — a tight, working, deployed flow proved visually in under 3 minutes.

---

## 2. Blanket Run — End-to-End Pipeline

### System Architecture (AWS-Native)

```text
[Volunteer / Shelter / Coordinator PWA] (Next.js + Tailwind on AWS Amplify)
        │ REST (HTTPS)                        ▲ Live Reroutes & Stock Updates (WSS)
        ▼                                     │
[API Gateway (HTTP + WebSocket)] ◄────────────┴──── [WebSocket Broadcaster Lambda]
        │                                                    ▲
        ▼                                                    │
[Core API Lambdas (SAM / Node or Python)]                    │
        │                                                    │
        ├──► [Amazon DynamoDB] ──(DynamoDB Streams)──► [Reconciliation Lambda]
        │     • Conditional Writes & TransactWriteItems       • Detects shelter need drop/spike
        │     • TTL lease expiry on stale claims              • Re-matches in-transit surplus
        │                                                    • Logs audit trail + pushes WSS alert
        └──► (Optional) [Strands Agents / Bedrock] for donation-pile intake → structured bundles
```

### Solving "The Hard Part"

#### A. Two Volunteers Claiming the Same Bundle (Optimistic Concurrency + Leases)
* Every claimable `Bundle` carries a `status` (`AVAILABLE`, `CLAIMED`, `IN_TRANSIT`, `DELIVERED`) and a monotonic `version` integer.
* Claiming a bundle executes an atomic DynamoDB **`TransactWriteItems`** transaction:
  * Updates `Bundle` with `ConditionExpression: "#status = :avail AND #version = :v"` (incrementing `version`, recording `claimedBy` and `leaseExpiresAt`).
  * Atomically decrements `availableQty` and increments `reservedQty` on the `CollectionPoint` inventory.
  * Creates the `VolunteerClaim` record.
* **Graceful Conflict Recovery:** The second volunteer's request fails safely with `ConditionalCheckFailedException` → `409 Conflict` plus **instant fallback bundle suggestions** nearby matching the target shelter's need.
* **No Zombie Locks:** A DynamoDB **TTL** on unconfirmed claims (e.g., 20–30 min pickup window) triggers DynamoDB Streams → Lambda to auto-release expired holds back to `AVAILABLE`.

#### B. Shelter Needs Changing Mid-Route (Event-Driven Reconciliation)
* `ShelterNeed` records track `requestedQty`, `committedQty` (active claims heading to that shelter), and `deliveredQty`.
* Whenever a shelter updates its needs mid-route (e.g., blanket demand drops from `40 → 15`, while another shelter marks XL jackets `URGENT`), **DynamoDB Streams** invoke the **Reconciliation Lambda**:
  1. Compares updated `requestedQty` against active `CLAIMED` / `IN_TRANSIT` claims targeting that shelter.
  2. Identifies excess/unneeded cargo in transit and finds nearby shelters with unmet demand ranked by urgency and distance.
  3. Sends a real-time **API Gateway WebSocket** alert to the volunteer with two atomic one-tap options:
     * **Accept Re-route** → single `TransactWriteItems` swaps the destination shelter and updates both shelters' `committedQty`.
     * **Return Surplus to Hub** → releases excess cargo back into collection-point stock cleanly.
* Every state transition (`CLAIM`, `CONFLICT_BLOCKED`, `LEASE_EXPIRED`, `MIDROUTE_REROUTE`, `DELIVERED`) is written to an append-only **`StockLedger`** table for full auditability.

### Core Product Surfaces
1. **Collection Points & Stock Board:** Live hub breakdown (`Available` / `Reserved` / `In-Transit`) + quick **"Pile → Bundle"** intake (optionally assisted by an AWS **Strands** agent parsing messy volunteer intake notes into structured, gradable bundles).
2. **Shelter Needs & Urgency Board:** Real-time shelter requests by item/size with fulfillment progress (`Delivered`, `In-Transit`, `Unmet`).
3. **Volunteer Run View + Live Audit Drawer:** Claim bundles, view active route/target shelter, handle instant mid-route reroute prompts, and inspect the live `StockLedger` audit log.

---

## 3. 72-Hour Execution Plan (Dec 17–20)

* **Phase 1 (Night 1 / Dec 18 Morning) — Foundation & State Machine:**
  * Scaffold repo with **AWS SAM** (`template.yaml` for DynamoDB w/ Streams & TTL, HTTP API, WebSocket API, Lambdas).
  * Implement and unit-test `claimBundle` (`TransactWriteItems`), `releaseExpiredClaim`, `updateShelterNeed`, and `reconcileInTransit`.
  * Seed realistic demo data (3 collection points, 4 shelters, ~12 bundles).
* **Phase 2 (Dec 18 Afternoon/Night) — Frontend & Real-Time Loop:**
  * Build Next.js/React PWA with the 3 core views + WebSocket client.
  * Wire `409 Conflict` fallback suggestions and mid-route reroute modal.
  * Deploy backend via `sam deploy` and frontend via **AWS Amplify** to lock in a live public URL.
* **Phase 3 (Dec 19) — UI Polish + Concurrency Proof Mode:**
  * Refine UI/UX (*Best UI* polish, crisp status badges, mobile-friendly volunteer view).
  * Add an in-app **Split-Screen Race Simulator / Audit Drawer** so judges can watch simultaneous claims and mid-route shelter updates resolve in real time.
  * Optionally integrate **Cognito** / **Cedar** policy checks for `Volunteer`, `ShelterAdmin`, and `Coordinator` permissions.
* **Phase 4 (Dec 20) — Verification, Docs & Video:**
  * Complete **SheerID student verification** on AWS Builder Center for all team members.
  * Finalize `README.md` with architecture diagram, live URL, and local setup instructions.
  * Record, verify (incognito YouTube check), and submit the **< 3-minute demo video** well before the deadline.

---

## 4. Demo Video Script (< 3 Minutes)

* **0:00–0:25 — Problem & Hook:** Donation piles vs. fast-changing winter shelter needs; why spreadsheets break on simultaneous claims and mid-route changes.
* **0:25–0:55 — Live App Walkthrough (Deployed AWS URL):** Collection Points, Shelter Needs, and creating a structured bundle from a donation pile.
* **0:55–1:40 — Proof #1 (Simultaneous Claim Race):** Two side-by-side volunteer sessions claim Bundle `#B-04` at the same time — Volunteer A locks it (`200 OK`), Volunteer B gets an instant `409 Conflict` + nearby alternative suggestion, and stock remains exact.
* **1:40–2:25 — Proof #2 (Mid-Route Shelter Change):** While Volunteer A is `In-Transit`, Shelter 1 drops its blanket need to `0` (while Shelter 2 marks blankets `Urgent`). Volunteer A receives an instant WebSocket reroute prompt, taps **Accept Reroute**, and the `StockLedger` + fulfillment counters reconcile cleanly.
* **2:25–2:50 — AWS Architecture Recap:** Amplify, API Gateway (REST + WebSockets), Lambda, and DynamoDB `TransactWriteItems` + Streams.

---

## 5. Repository Structure & Running Locally / Deploying with AWS SAM

```text
├── template.yaml          # AWS SAM template (DynamoDB + Streams + TTL, HTTP + WebSocket APIs, Lambdas)
├── samconfig.toml         # SAM deploy configuration
├── backend/
│   ├── core/              # Shared domain models, DynamoStore (TransactWriteItems) & MemoryStore, BlanketRunService
│   ├── handlers/          # AWS Lambda handlers (api.py, streams.py, ws.py)
│   ├── local_server.py    # FastAPI + WebSocket local dev server running the exact same service
│   └── tests/             # Concurrency race, mid-route reroute, TTL expiry & Lambda handler tests
└── frontend/              # React + Vite + TypeScript operational dashboard & race simulator
```

### Run Locally (Instant Dev Mode)
1. **Start the local API + WebSocket server** (using `ml_env` or any Python env with `fastapi`, `uvicorn`, `pydantic`):
   ```bash
   uvicorn backend.local_server:app --reload --port 8000
   ```
   *(If running from repo root on WSL: `PYTHONPATH=backend /home/mriga/miniconda3/envs/ml_env/bin/uvicorn backend.local_server:app --reload --port 8000`)*
2. **Start the frontend:**
   ```bash
   cd frontend
   npm install
   npm run dev
   ```
3. **Run concurrency & reconciliation tests:**
   ```bash
   /home/mriga/miniconda3/envs/ml_env/bin/pytest -v backend/tests
   ```

### Deploy Live to AWS (Ship It)
1. Build and deploy the backend with **AWS SAM CLI**:
   ```bash
   sam build
   sam deploy --guided
   ```
2. Copy the `HttpApiUrl` and `WebSocketUrl` outputs into `frontend/.env.production`:
   ```env
   VITE_API_URL=https://<your-http-api-id>.execute-api.<region>.amazonaws.com/prod
   VITE_WS_URL=wss://<your-ws-api-id>.execute-api.<region>.amazonaws.com/prod
   ```
3. Build `frontend/` (`npm run build`) and deploy `frontend/dist` to **AWS Amplify Hosting** (or S3 + CloudFront).

