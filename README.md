# GEICO Billing Platform

[![Java](https://img.shields.io/badge/Java-17-orange.svg)](https://www.oracle.com/java/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2-brightgreen.svg)](https://spring.io/projects/spring-boot)
[![Build](https://img.shields.io/badge/build-Maven-red.svg)](https://maven.apache.org/)
[![Tests](https://img.shields.io/badge/tests-51%20passing-brightgreen.svg)](#testing)

A **production-grade insurance billing backend** built with Java 17 + Spring Boot 3.  
Covers the complete premium billing lifecycle — policy creation, invoice generation, idempotent payment processing, double-entry ledger, state machine-driven status management, and automated nightly reconciliation.

---

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Core Design Decisions](#core-design-decisions)
4. [Domain Model](#domain-model)
5. [Policy State Machine](#policy-state-machine)
6. [Database Schema](#database-schema)
7. [Service Layer](#service-layer)
8. [API Reference](#api-reference)
9. [Event System](#event-system)
10. [Scheduled Jobs](#scheduled-jobs)
11. [Quick Start](#quick-start)
12. [Testing](#testing)
13. [Production Migration Guide](#production-migration-guide)
14. [Project Structure](#project-structure)
15. [Design Principles](#design-principles)

---

## Overview

GEICO serves 17 million+ policyholders. Every policy has a billing schedule. Every missed payment must trigger the right sequence of events — grace period, lapse, reinstatement — according to that policy's US state regulations. Every dollar collected must be accounted for in a double-entry ledger and reconciled against the bank nightly.

| Capability | Description |
|---|---|
| **Invoice Generation** | Scheduled per billing frequency (monthly / quarterly / annual) |
| **Payment Processing** | Idempotent card, ACH, check, and autopay via payment gateway |
| **Double-Entry Ledger** | Append-only, immutable accounting for every financial event |
| **State Machine** | Table-driven policy status transitions with per-state regulatory rules |
| **Reconciliation** | Nightly comparison of ledger balance vs actual bank balance |
| **Per-State Rules** | Grace periods, late fees, reinstatement windows vary by US state |
| **Event Bus** | Kafka-equivalent publish/subscribe for decoupled service communication |

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                          CLIENT LAYER                                    │
│         Web App  ·  Mobile App  ·  Agent Portal  ·  Internal Tools      │
└──────────────────────────────┬───────────────────────────────────────────┘
                               │  HTTP / JSON
┌──────────────────────────────▼───────────────────────────────────────────┐
│                         REST API LAYER                                   │
│                                                                          │
│  PolicyController          InvoiceController                             │
│  POST /v1/policies          POST /v1/invoices                            │
│  GET  /v1/policies/{id}     GET  /v1/invoices/{id}                       │
│  POST /v1/policies/cancel   DELETE /v1/invoices/{id}  (void)             │
│  POST /v1/policies/reinstate                                             │
│                                                                          │
│  PaymentController          ReconciliationController                     │
│  POST /v1/payments           POST /v1/reconciliation/run                 │
│  POST /v1/payments/refund    GET  /v1/reconciliation/runs                │
│  GET  /v1/ledger/balance     GET  /v1/reconciliation/gaps                │
└──────────────────────────────┬───────────────────────────────────────────┘
                               │
┌──────────────────────────────▼───────────────────────────────────────────┐
│                        SERVICE LAYER                                     │
│                                                                          │
│  ┌───────────────────┐  ┌────────────────────────────────────────────┐   │
│  │  InvoiceService   │  │            PaymentService                  │   │
│  │                   │  │                                            │   │
│  │  generateInvoice  │  │  1. Check idempotency_key  (before call)   │   │
│  │  (idempotent on   │  │  2. Validate policy + invoice              │   │
│  │   same period)    │  │  3. Write PENDING to DB                    │   │
│  │  voidInvoice      │  │  4. Call PaymentGateway  ← external I/O   │   │
│  │  markOverdue      │  │  5. Update status + ledger + orchestrate   │   │
│  └───────────────────┘  └────────────────────────────────────────────┘   │
│                                                                          │
│  ┌───────────────────┐  ┌────────────────────────────────────────────┐   │
│  │   LedgerService   │  │     PolicyOrchestrationService             │   │
│  │                   │  │                                            │   │
│  │  recordPayment    │  │  payment_succeeded → ACTIVE                │   │
│  │  recordRefund     │  │  payment_failed    → GRACE_PERIOD          │   │
│  │  recordCorrection │  │  grace_expired     → LAPSED                │   │
│  │  APPEND-ONLY      │  │  reinstatement     → ACTIVE                │   │
│  └───────────────────┘  │  cancel            → CANCELLED             │   │
│                         └────────────────────────────────────────────┘   │
│                                                                          │
│  ┌────────────────────────────┐  ┌────────────────────────────────────┐  │
│  │   ReconciliationService    │  │        EventBusService             │  │
│  │                            │  │                                    │  │
│  │  ledger vs bank nightly    │  │  Persist event to DB first,        │  │
│  │  gap > $1 → P1 alert       │  │  then dispatch to subscribers.     │  │
│  │                            │  │  Replace: KafkaTemplate            │  │
│  └────────────────────────────┘  └────────────────────────────────────┘  │
└──────────────────────────────┬───────────────────────────────────────────┘
                               │
┌──────────────────────────────▼───────────────────────────────────────────┐
│                    PolicyBillingStateMachine                              │
│    Table-driven Map<"STATE::EVENT", nextState> — no if-else chains       │
│    InvalidStateTransitionException on any unlisted combination           │
└──────────────────────────────┬───────────────────────────────────────────┘
                               │
┌──────────────────────────────▼───────────────────────────────────────────┐
│                    PaymentGateway (Simulated)                            │
│    Simulates Braintree / Stripe / Adyen                                  │
│    Configurable failure rate (default 10%)                               │
│    Replace with real SDK for production                                  │
└──────────────────────────────┬───────────────────────────────────────────┘
                               │
┌──────────────────────────────▼───────────────────────────────────────────┐
│             JPA Repository Layer + H2 In-Memory Database                 │
│                                                                          │
│   policies         invoices          payments                            │
│   ledger_entries   billing_events    state_billing_rules                 │
│   reconciliation_runs                                                    │
│                                                                          │
│   → Swap H2 for PostgreSQL: change 3 lines in application.properties    │
└──────────────────────────────────────────────────────────────────────────┘
```

---

## Core Design Decisions

### 1. Idempotency — Preventing Double Charges

**The problem:** The network between the billing service and the payment gateway is unreliable. If the gateway charges the customer but the response is lost, what happens when the client retries?

**Without idempotency:** the customer is charged twice.

**Solution — Three layers of defence:**

```
CLIENT generates idempotency_key = UUID.randomUUID()
This key represents one payment intent.
It is sent on every attempt, including retries.

┌──────────────────────────────────────────────────────────────────────┐
│  Layer 1: Application guard — before any gateway call                │
│                                                                      │
│  existing = paymentRepo.findByIdempotencyKey(key)                    │
│  if (existing.isPresent()) return existing.get()   ← STOP here      │
│                                                                      │
│  → Gateway is NEVER called again for the same key                   │
└──────────────────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────────────────┐
│  Layer 2: Database UNIQUE constraint                                 │
│                                                                      │
│  idempotency_key TEXT NOT NULL UNIQUE                                │
│                                                                      │
│  → Even if two threads race, only one INSERT succeeds               │
└──────────────────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────────────────┐
│  Layer 3: Write PENDING before calling gateway                       │
│                                                                      │
│  Step 1: save(PENDING, idempotency_key)   ← DB commit               │
│  Step 2: gateway.charge(...)             ← external I/O             │
│  Step 3: save(SUCCEEDED or FAILED)       ← DB commit                │
│                                                                      │
│  Crash between 1 and 2: next retry finds PENDING at Layer 1         │
│  Crash between 2 and 3: gateway idempotency key handles it         │
└──────────────────────────────────────────────────────────────────────┘
```

**Critical:** Steps 1–3 are **not in a single `@Transactional` block**. Holding a DB connection open during a 200–800ms gateway call exhausts the connection pool at scale. At 500 TPS with 500ms gateway latency, you would need 250 simultaneous open connections just for payment calls.

---

### 2. Double-Entry Ledger — Append-Only Accounting

**Every financial event produces two ledger entries. The table is never updated or deleted.**

```
Event: Customer pays $150 premium
───────────────────────────────────────────────────────────────────
  DEBIT  bank_account         $150   (money comes in)
  CREDIT premium_receivable   $150   (liability reduced)

Event: Customer receives $150 refund
───────────────────────────────────────────────────────────────────
  DEBIT  refund_payable        $150   (liability created)
  CREDIT bank_account          $150   (money goes out)

Balance verification:
  bank_account net = SUM(debits) - SUM(credits)
                   = $150 - $150 = $0   (after refund, correct)

Reconciliation:
  bank_account net  ≠  actual bank balance  →  GAP DETECTED  →  P1 alert
```

The `LedgerEntry` entity has **no setters**. It is constructed once and immutable. If an error occurred in a previous entry, a **correction entry** (with reversed debit/credit) is written. This preserves a complete, auditable history of every financial event — required by insurance regulators.

---

### 3. Table-Driven State Machine — No If-Else

**The problem:** Policy billing status has complex transition rules. If-else chains grow quadratically with each new state and become untestable.

**Solution:** A `Map<"STATE::EVENT", nextState>` is the complete transition table. Any combination not in the map throws `InvalidStateTransitionException` immediately.

```
TRANSITION TABLE:
┌──────────────────────────────┬────────────────────────────────┬─────────────────────────────┐
│ Current State                │ Event                          │ Next State                  │
├──────────────────────────────┼────────────────────────────────┼─────────────────────────────┤
│ ACTIVE                       │ PAYMENT_SUCCEEDED              │ ACTIVE          (idempotent)│
│ ACTIVE                       │ PAYMENT_FAILED                 │ GRACE_PERIOD                │
│ ACTIVE                       │ CANCEL_REQUESTED               │ CANCELLED                   │
│ GRACE_PERIOD                 │ PAYMENT_SUCCEEDED              │ ACTIVE                      │
│ GRACE_PERIOD                 │ GRACE_PERIOD_EXPIRED           │ LAPSED                      │
│ GRACE_PERIOD                 │ CANCEL_REQUESTED               │ CANCELLED                   │
│ LAPSED                       │ REINSTATEMENT_PAYMENT_RECEIVED │ REINSTATEMENT_PENDING       │
│ LAPSED                       │ CANCEL_REQUESTED               │ CANCELLED                   │
│ REINSTATEMENT_PENDING        │ REINSTATEMENT_APPROVED         │ ACTIVE                      │
│ REINSTATEMENT_PENDING        │ CANCEL_REQUESTED               │ CANCELLED                   │
│ CANCELLED                    │ (any)                          │ → throws exception          │
└──────────────────────────────┴────────────────────────────────┴─────────────────────────────┘
```

Adding a new state = adding rows to the map. The machine is fully deterministic. Every cell is one unit test.

---

### 4. Per-State Billing Rules — Configuration Over Code

Insurance is regulated at the US state level. California prohibits late fees. Texas allows $25. New York requires 15-day grace periods. These rules change when legislatures amend insurance law — **they should not require a code deployment**.

```sql
state_code | grace_period_days | late_fee_allowed | late_fee_cents | reinstatement_days
-----------+-------------------+------------------+----------------+-------------------
CA         |       10          |     false        |       0        |        30
TX         |       10          |     true         |    2500        |        30
NY         |       15          |     false        |       0        |        60
FL         |       10          |     true         |    2000        |        30
DEFAULT    |       10          |     true         |    2500        |        30
```

`StateBillingRulesService` falls back to DEFAULT if no state-specific rule exists.

---

### 5. Event-Driven Orchestration — Decoupled Services

When a payment succeeds, multiple independent things must happen: update the invoice, reduce the policy balance, write to the ledger, change the policy status. If these are chained synchronously, a failure in step 4 can leave the system inconsistent.

```
PaymentService.processPayment()
    │
    ├── [TX #1] save Payment(SUCCEEDED)
    │           update Invoice.amountPaid
    │           update Policy.currentBalance
    │           write LedgerEntry (debit/credit)
    │
    └── eventBus.publish(PAYMENT_SUCCEEDED)
               │
               ├── [TX #2] persist BillingEvent to DB   ← event is never lost
               │
               └── ApplicationEventPublisher.dispatch()
                        │
                        └── PolicyOrchestrationService (async)
                                 ├── drive state machine → ACTIVE
                                 └── publish POLICY_STATUS_CHANGED
```

The event is persisted **before** dispatch. If async dispatch fails, the event can be replayed from `billing_events`. In production: replace `ApplicationEventPublisher` with `KafkaTemplate` — the interface is identical.

---

## Domain Model

```
Policy
│   policy_id (PK) · holder_name · holder_email · premium_amount_cents
│   billing_frequency · billing_day · state_code · billing_status
│   current_balance_cents · next_due_date · grace_period_start_date
│
│   getPeriodPremiumCents()   → annual / 12 | annual / 4 | annual
│   canAcceptPayment()        → billing_status ≠ CANCELLED or LAPSED
│
├──── Invoice (1:many)
│       invoice_id (PK) · policy_id (FK) · period_start · period_end
│       amount_due_cents (IMMUTABLE) · amount_paid_cents · status · due_date
│
│       getOutstandingCents()  → amount_due - amount_paid
│       applyPayment(amount)   → adds to amount_paid, marks PAID when satisfied
│       canAcceptPayment()     → status is PENDING or OVERDUE
│
│       └──── Payment (1:many)
│               payment_id (PK) · policy_id · invoice_id · amount_cents
│               payment_method · idempotency_key (UNIQUE) · status
│               gateway_transaction_id · failure_reason · attempt_count
│
│               markSucceeded(txId)  → status = SUCCEEDED
│               markFailed(reason)   → status = FAILED
│               markRefunded()       → status = REFUNDED
│
│               └──── LedgerEntry (1:many, APPEND-ONLY)
│                       entry_id (PK) · payment_id (FK) · entry_type
│                       debit_account · credit_account · amount_cents
│                       description · created_at  (no updated_at)
│
├──── BillingEvent (audit log)
│       event_id (PK) · event_type · reference_id · payload (JSON) · created_at
│
├──── StateBillingRule (1 per state)
│       state_code (PK) · grace_period_days · reinstatement_days
│       late_fee_allowed · late_fee_amount_cents · mandatory_notice_days
│
└──── ReconciliationRun (history)
        run_id (PK) · ledger_balance_cents · actual_balance_cents
        gap_cents · gap_percentage · status · entries_checked · created_at
```

---

## Policy State Machine

```
                         ┌─────────────────────────────────┐
                         │  payment_succeeded (idempotent) │
                         ▼                                 │
              ┌──────────────────┐                         │
  new ──────► │     ACTIVE       │ ◄───────────────────────┘
  policy      └──────────────────┘
                    │        │
       payment_     │        │ cancel_requested
       failed       │        ▼
                    │   ┌────────────┐
                    │   │ CANCELLED  │ ◄─── (from any state)
                    │   │ (terminal) │
                    │   └────────────┘
                    ▼
         ┌──────────────────────┐
         │    GRACE_PERIOD      │
         │                      │
         │  grace_period_start  │ ──── payment_succeeded ────► ACTIVE
         │  recorded on entry   │
         │  duration per state  │ ──── cancel_requested ─────► CANCELLED
         └──────────────────────┘
                    │
          grace_period_expired
          (nightly scheduler)
                    │
                    ▼
         ┌──────────────────────┐
         │       LAPSED         │
         │                      │ ──── cancel_requested ─────► CANCELLED
         └──────────────────────┘
                    │
          reinstatement_payment
          _received
                    │
                    ▼
         ┌────────────────────────────┐
         │   REINSTATEMENT_PENDING    │
         │                            │ ──── cancel_requested ─► CANCELLED
         └────────────────────────────┘
                    │
          reinstatement_approved
                    │
                    ▼
                 ACTIVE
```

Grace period duration is per-state (10 days TX/CA/FL, 15 days NY). The nightly job at 01:00 checks every policy in `GRACE_PERIOD`, looks up the state rules, and lapses any policy where `gracePeriodStartDate + gracePeriodDays <= today`.

---

## Database Schema

```sql
-- All monetary values stored in cents (INTEGER) — never FLOAT
-- This eliminates floating-point drift in financial calculations

CREATE TABLE policies (
  policy_id              TEXT PRIMARY KEY,
  holder_name            TEXT NOT NULL,
  holder_email           TEXT NOT NULL,
  premium_amount_cents   INTEGER NOT NULL,
  billing_frequency      TEXT NOT NULL CHECK(billing_frequency IN ('MONTHLY','QUARTERLY','ANNUAL')),
  billing_day            INTEGER NOT NULL CHECK(billing_day BETWEEN 1 AND 28),
  state_code             TEXT NOT NULL,
  billing_status         TEXT NOT NULL DEFAULT 'ACTIVE'
                         CHECK(billing_status IN
                           ('ACTIVE','GRACE_PERIOD','LAPSED','REINSTATEMENT_PENDING','CANCELLED')),
  current_balance_cents  INTEGER NOT NULL DEFAULT 0,
  next_due_date          TEXT,
  grace_period_start_date TEXT,
  created_at             TEXT NOT NULL,
  updated_at             TEXT NOT NULL
);

-- Invoices are IMMUTABLE once created. amount_due_cents is set and never changed.
-- Corrections void the invoice and create a replacement.
CREATE TABLE invoices (
  invoice_id        TEXT PRIMARY KEY,
  policy_id         TEXT NOT NULL REFERENCES policies(policy_id),
  period_start      TEXT NOT NULL,
  period_end        TEXT NOT NULL,
  amount_due_cents  INTEGER NOT NULL,       -- SET ONCE, updatable=false in JPA
  amount_paid_cents INTEGER NOT NULL DEFAULT 0,
  status            TEXT NOT NULL DEFAULT 'PENDING'
                    CHECK(status IN ('PENDING','PAID','OVERDUE','VOIDED')),
  due_date          TEXT NOT NULL,
  created_at        TEXT NOT NULL,
  updated_at        TEXT NOT NULL
);

-- The UNIQUE constraint on idempotency_key is the database-level
-- guarantee against double charges. Application-level check is the first
-- line; this is the last line.
CREATE TABLE payments (
  payment_id              TEXT PRIMARY KEY,
  policy_id               TEXT NOT NULL REFERENCES policies(policy_id),
  invoice_id              TEXT NOT NULL REFERENCES invoices(invoice_id),
  amount_cents            INTEGER NOT NULL,
  payment_method          TEXT NOT NULL CHECK(payment_method IN ('CARD','ACH','CHECK','AUTOPAY')),
  idempotency_key         TEXT NOT NULL UNIQUE,   -- ← HARD GUARD against double-charge
  status                  TEXT NOT NULL DEFAULT 'PENDING'
                          CHECK(status IN ('PENDING','PROCESSING','SUCCEEDED','FAILED','REFUNDED')),
  gateway_transaction_id  TEXT,
  failure_reason          TEXT,
  attempt_count           INTEGER NOT NULL DEFAULT 1,
  created_at              TEXT NOT NULL,
  updated_at              TEXT NOT NULL
);

-- APPEND-ONLY. No UPDATE. No DELETE. Corrections create new offsetting entries.
-- The LedgerEntry JPA entity has no setters — immutability enforced in Java too.
CREATE TABLE ledger_entries (
  entry_id        TEXT PRIMARY KEY,
  payment_id      TEXT NOT NULL REFERENCES payments(payment_id),
  entry_type      TEXT NOT NULL CHECK(entry_type IN ('PAYMENT','REFUND','ADJUSTMENT','CORRECTION')),
  debit_account   TEXT NOT NULL,
  credit_account  TEXT NOT NULL,
  amount_cents    INTEGER NOT NULL CHECK(amount_cents > 0),
  description     TEXT NOT NULL,
  created_at      TEXT NOT NULL
  -- NO updated_at — this row can never be modified
);

CREATE TABLE billing_events (
  event_id     TEXT PRIMARY KEY,
  event_type   TEXT NOT NULL,
  reference_id TEXT,
  payload      TEXT NOT NULL,  -- JSON
  created_at   TEXT NOT NULL
);

CREATE TABLE state_billing_rules (
  state_code             TEXT PRIMARY KEY,
  grace_period_days      INTEGER NOT NULL DEFAULT 10,
  reinstatement_days     INTEGER NOT NULL DEFAULT 30,
  late_fee_allowed       BOOLEAN NOT NULL DEFAULT FALSE,
  late_fee_amount_cents  INTEGER NOT NULL DEFAULT 0,
  mandatory_notice_days  INTEGER NOT NULL DEFAULT 10
);

CREATE TABLE reconciliation_runs (
  run_id                TEXT PRIMARY KEY,
  ledger_balance_cents  INTEGER NOT NULL,
  actual_balance_cents  INTEGER NOT NULL,
  gap_cents             INTEGER NOT NULL,
  gap_percentage        REAL NOT NULL,
  status                TEXT NOT NULL CHECK(status IN ('BALANCED','GAP_DETECTED')),
  entries_checked       INTEGER NOT NULL,
  created_at            TEXT NOT NULL
);

-- Performance indexes
CREATE INDEX idx_invoices_policy_id  ON invoices(policy_id);
CREATE INDEX idx_invoices_status     ON invoices(status);
CREATE INDEX idx_invoices_due_date   ON invoices(due_date);
CREATE INDEX idx_payments_policy_id  ON payments(policy_id);
CREATE INDEX idx_payments_invoice_id ON payments(invoice_id);
CREATE INDEX idx_payments_idem_key   ON payments(idempotency_key);
CREATE INDEX idx_ledger_payment_id   ON ledger_entries(payment_id);
CREATE INDEX idx_ledger_debit        ON ledger_entries(debit_account);
CREATE INDEX idx_ledger_credit       ON ledger_entries(credit_account);
```

---

## Service Layer

### InvoiceService
Generates invoices on the billing schedule. **Idempotent on (policyId + periodStart + periodEnd)** — calling generate twice for the same period returns the existing invoice without creating a duplicate. The daily scheduled job (`@Scheduled`) generates invoices for any policy whose `billing_day` matches today. A separate job marks PENDING invoices OVERDUE when their due date passes.

### PaymentService
The most critical service. Implements the **five-step idempotency protocol**:

1. Check `idempotency_key` in DB. If found → return cached result immediately. Gateway never called.
2. Validate policy can accept payment (`billing_status ≠ CANCELLED/LAPSED`).
3. Validate invoice can accept payment (`status ∈ {PENDING, OVERDUE}`).
4. Write `PENDING` payment to DB **outside** the gateway transaction (avoids connection exhaustion).
5. Call `PaymentGateway`. On success: update invoice + policy balance + write ledger entry + drive state machine. On failure: mark FAILED + drive state machine.

### LedgerService
Append-only double-entry accounting. `LedgerEntry` has no setters — immutable in Java and the DB. Standard accounts: `bank_account`, `premium_receivable`, `refund_payable`, `late_fee_income`. The `getTotalCollectedCents()` method is the single source of truth for reconciliation — it computes `SUM(debit bank_account) - SUM(credit bank_account)`.

### PolicyOrchestrationService
Receives payment outcome events and applies them to `PolicyBillingStateMachine`. Also runs the nightly grace period expiry job: for each policy in `GRACE_PERIOD`, it looks up state-specific `grace_period_days`, adds it to `grace_period_start_date`, and lapses the policy if the expiry date has passed.

### ReconciliationService
Compares `LedgerService.getTotalCollectedCents()` against the actual bank balance. Any gap above tolerance (default $1.00 = 100 cents) writes a `GAP_DETECTED` record and fires a `RECONCILIATION_GAP_DETECTED` event that would page on-call in production. In production: actual balance comes from the bank's settlement file or API.

### EventBusService
Events are persisted to `billing_events` synchronously before dispatch. This guarantees the event is never lost even if the async subscriber fails. `BillingDomainEvent` is dispatched via Spring's `ApplicationEventPublisher`. **To switch to Kafka:** replace `ApplicationEventPublisher` with `KafkaTemplate` in `EventBusService`. Replace `@EventListener` on subscribers with `@KafkaListener`. Two classes change. Nothing else does.

---

## API Reference

All endpoints return a consistent envelope:
```json
{
  "success": true,
  "data":    { ... },
  "error":   null,
  "timestamp": "2026-04-07T10:30:00"
}
```

### Policies

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/v1/policies` | Create a policy |
| `GET` | `/v1/policies` | List all policies |
| `GET` | `/v1/policies?status=GRACE_PERIOD` | Filter by billing status |
| `GET` | `/v1/policies/{id}` | Get a specific policy |
| `POST` | `/v1/policies/{id}/cancel` | Cancel a policy |
| `POST` | `/v1/policies/{id}/reinstate` | Approve reinstatement |

**Create policy request:**
```json
{
  "policyId":           "POL-001",
  "holderName":         "Maria Rodriguez",
  "holderEmail":        "maria@example.com",
  "premiumAmountCents": 120000,
  "billingFrequency":   "MONTHLY",
  "billingDay":         1,
  "stateCode":          "TX",
  "nextDueDate":        "2026-05-01"
}
```

### Invoices

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/v1/invoices` | Generate an invoice (idempotent on same period) |
| `GET` | `/v1/invoices/{id}` | Get invoice by ID |
| `GET` | `/v1/policies/{id}/invoices` | All invoices for a policy |
| `GET` | `/v1/policies/{id}/invoices/pending` | Pending invoices only |
| `DELETE` | `/v1/invoices/{id}` | Void an invoice (cannot void PAID — refund instead) |

### Payments

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/v1/payments` | Process payment — **idempotent via `idempotencyKey`** |
| `GET` | `/v1/payments/{id}` | Get payment status |
| `GET` | `/v1/policies/{id}/payments` | All payments for a policy |
| `POST` | `/v1/payments/{id}/refund` | Refund a succeeded payment |
| `GET` | `/v1/ledger/balance/{account}` | Get account balance from ledger |

**Process payment request:**
```json
{
  "policyId":       "POL-001",
  "invoiceId":      "INV-ABC123",
  "amountCents":    10000,
  "paymentMethod":  "CARD",
  "idempotencyKey": "f47ac10b-58cc-4372-a567-0e02b2c3d479"
}
```

> **IMPORTANT:** Generate one UUID per payment intent (before the first attempt). Reuse the same key on all retries. The server returns the existing result — no double charge.

On retry with the same `idempotencyKey`:
```json
{ "success": true, "data": { "paymentId": "PAY-...", "status": "SUCCEEDED" } }
```
Same response. No second charge. No error.

**Available ledger accounts for balance query:**
- `bank_account` — net cash received
- `premium_receivable` — outstanding premium obligations
- `refund_payable` — pending refund liabilities
- `late_fee_income` — late fee revenue

### Reconciliation

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/v1/reconciliation/run` | Trigger a reconciliation run |
| `POST` | `/v1/reconciliation/run?actualBalanceCents=140000` | Run with known actual balance |
| `GET` | `/v1/reconciliation/runs` | Last 10 reconciliation runs |
| `GET` | `/v1/reconciliation/gaps` | Only gap-detected runs |

**Reconciliation response:**
```json
{
  "success": true,
  "data": {
    "runId":                "RECON-A1B2C3D4",
    "timestamp":            "2026-04-07T02:00:00",
    "ledgerBalanceCents":   140000,
    "actualBalanceCents":   140000,
    "gapCents":             0,
    "gapPercentage":        0.0,
    "status":               "BALANCED",
    "entriesChecked":       24
  }
}
```

---

## Event System

Every significant billing event is persisted to `billing_events` before dispatch.

| Event | Trigger | Key Subscriber |
|---|---|---|
| `INVOICE_CREATED` | Invoice generated | Notification service |
| `PAYMENT_INITIATED` | PENDING record written | Audit log |
| `PAYMENT_SUCCEEDED` | Gateway success | `PolicyOrchestrationService` |
| `PAYMENT_FAILED` | Gateway failure | `PolicyOrchestrationService`, retry scheduler |
| `PAYMENT_REFUNDED` | Refund processed | Notification, ledger update |
| `GRACE_PERIOD_STARTED` | Payment failure → grace | Notification (send warning letter) |
| `GRACE_PERIOD_EXPIRED` | Nightly job lapses policy | Regulatory reporting |
| `POLICY_STATUS_CHANGED` | Any state transition | Audit trail |
| `POLICY_LAPSED` | Grace period expires | Regulatory reporting, notification |
| `REINSTATEMENT_APPROVED` | Admin approves reinstatement | Notification |
| `RECONCILIATION_COMPLETE` | Nightly recon balanced | Dashboard |
| `RECONCILIATION_GAP_DETECTED` | Gap above tolerance | **P1 alert → on-call** |

### Swapping to Kafka (2 changes)

```java
// EventBusService.java

// BEFORE — Spring Events:
private final ApplicationEventPublisher publisher;
publisher.publishEvent(new BillingDomainEvent(type, referenceId, payload));

// AFTER — Kafka:
private final KafkaTemplate<String, Object> kafkaTemplate;
kafkaTemplate.send("billing-events", referenceId, payload);
```

```java
// Any subscriber (e.g. PolicyOrchestrationService)

// BEFORE:
@EventListener
public void onEvent(BillingDomainEvent event) { ... }

// AFTER:
@KafkaListener(topics = "billing-events", groupId = "policy-orchestration")
public void onEvent(BillingDomainEvent event) { ... }
```

---

## Scheduled Jobs

| Method | Cron | Time | Description |
|---|---|---|---|
| `generateDailyInvoices` | `0 0 0 * * *` | 00:00 | Generate invoices for policies whose `billing_day` = today |
| `markOverdueInvoices` | `0 5 0 * * *` | 00:05 | Mark PENDING invoices OVERDUE where `due_date` < yesterday |
| `expireGracePeriods` | `0 0 1 * * *` | 01:00 | Lapse policies where grace period has expired per state rules |
| `nightlyReconciliation` | `0 0 2 * * *` | 02:00 | Compare ledger vs bank; P1 alert on gap > $1 |

All jobs use per-policy exception handling — a failure on one policy does not abort the job for the rest. Failures are logged with the policy ID for investigation.

---

## Quick Start

### Prerequisites
- Java 17 or later
- Maven 3.8 or later

### Run
```bash
git clone https://github.com/your-org/geico-billing-platform.git
cd geico-billing-platform
mvn spring-boot:run
```

Server starts on **http://localhost:8080**

H2 web console: **http://localhost:8080/h2-console**
- JDBC URL: `jdbc:h2:mem:billingdb`
- Username: `sa`  Password: *(blank)*

Seed data: 16 state billing rules + 5 sample policies (POL-001 through POL-005) created at startup from `data.sql`.

### End-to-End curl Walkthrough

```bash
# 1. Create a policy
curl -s -X POST http://localhost:8080/v1/policies \
  -H "Content-Type: application/json" \
  -d '{
    "policyId": "POL-DEMO", "holderName": "Maria Rodriguez",
    "holderEmail": "maria@example.com", "premiumAmountCents": 120000,
    "billingFrequency": "MONTHLY", "billingDay": 1,
    "stateCode": "TX", "nextDueDate": "2026-05-01"
  }' | python3 -m json.tool

# 2. Generate invoice (note the invoiceId in the response)
curl -s -X POST http://localhost:8080/v1/invoices \
  -H "Content-Type: application/json" \
  -d '{
    "policyId": "POL-DEMO",
    "periodStart": "2026-05-01",
    "periodEnd": "2026-05-31",
    "dueDate": "2026-05-01"
  }' | python3 -m json.tool

# 3. Process payment (replace INV-XXXXXX with actual invoiceId)
curl -s -X POST http://localhost:8080/v1/payments \
  -H "Content-Type: application/json" \
  -d '{
    "policyId": "POL-DEMO",
    "invoiceId": "INV-XXXXXX",
    "amountCents": 10000,
    "paymentMethod": "CARD",
    "idempotencyKey": "f47ac10b-58cc-4372-a567-0e02b2c3d479"
  }' | python3 -m json.tool

# 4. Retry with the same key — safe, returns cached result
curl -s -X POST http://localhost:8080/v1/payments \
  -H "Content-Type: application/json" \
  -d '{
    "policyId": "POL-DEMO",
    "invoiceId": "INV-XXXXXX",
    "amountCents": 10000,
    "paymentMethod": "CARD",
    "idempotencyKey": "f47ac10b-58cc-4372-a567-0e02b2c3d479"
  }' | python3 -m json.tool
# → SAME payment returned. No second charge.

# 5. Check ledger
curl -s http://localhost:8080/v1/ledger/balance/bank_account | python3 -m json.tool

# 6. Run reconciliation
curl -s -X POST http://localhost:8080/v1/reconciliation/run | python3 -m json.tool
```

---

## Testing

### Run all tests
```bash
mvn test
```

### Test coverage
```bash
mvn test jacoco:report
open target/site/jacoco/index.html
```

### Test inventory

| Class | Type | Cases | What it covers |
|---|---|---|---|
| `PolicyBillingStateMachineTest` | Unit | 15 | Every valid transition, every invalid transition, terminal state detection, `canTransition()` |
| `PaymentServiceTest` | Unit | 6 | Idempotency (gateway never called on duplicate key), success flow, failure flow, overpayment rejection, cancelled policy rejection, unknown policy |
| `LedgerServiceTest` | Unit | 6 | Double-entry entry types, zero-amount rejection, net balance calculation, refund entries, entry retrieval |
| `InvoiceServiceTest` | Unit | 7 | Monthly premium calculation ($100/month), quarterly ($600/quarter), idempotency on same period, cancelled policy guard, unknown policy, void paid invoice guard |
| `PolicyOrchestrationServiceTest` | Unit | 10 | All state transitions via orchestrator, grace period date set on failure, grace period cleared on success, cancel from all states, reinstatement approval |
| `ReconciliationServiceTest` | Unit | 4 | Balanced result, gap above tolerance, gap within tolerance, recent runs delegation |
| `BillingIntegrationTest` | Integration | 12 | Full Spring Boot + H2: create policy, get policy, get unknown (404), cancel, generate invoice, invoice idempotency, process payment, payment idempotency proof, reconciliation run, gap detection, recent runs, ledger balance |

---

## Production Migration Guide

### Switch H2 → PostgreSQL

**pom.xml** — remove H2, add PostgreSQL:
```xml
<dependency>
  <groupId>org.postgresql</groupId>
  <artifactId>postgresql</artifactId>
  <scope>runtime</scope>
</dependency>
```

**application.properties:**
```properties
spring.datasource.url=jdbc:postgresql://localhost:5432/billing
spring.datasource.driver-class-name=org.postgresql.Driver
spring.datasource.username=billing_user
spring.datasource.password=your_password
spring.jpa.database-platform=org.hibernate.dialect.PostgreSQLDialect
spring.jpa.hibernate.ddl-auto=validate
spring.sql.init.mode=never
```

**Add Flyway for schema migrations:**
```xml
<dependency>
  <groupId>org.flywaydb</groupId>
  <artifactId>flyway-core</artifactId>
</dependency>
```
Place SQL migration files in `src/main/resources/db/migration/V1__initial_schema.sql`.

### Switch Spring Events → Kafka

```xml
<dependency>
  <groupId>org.springframework.kafka</groupId>
  <artifactId>spring-kafka</artifactId>
</dependency>
```

```properties
spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.consumer.group-id=billing-service
spring.kafka.consumer.auto-offset-reset=earliest
```

In `EventBusService.java`: replace `ApplicationEventPublisher` with `KafkaTemplate<String, Object>`.  
In subscribers: replace `@EventListener` with `@KafkaListener(topics = "billing-events")`.

### Connection Pool (HikariCP) — production tuning

```properties
spring.datasource.hikari.maximum-pool-size=20
spring.datasource.hikari.minimum-idle=5
spring.datasource.hikari.connection-timeout=20000
spring.datasource.hikari.idle-timeout=300000
spring.datasource.hikari.max-lifetime=1800000
```

The `PaymentService` deliberately does **not** hold a DB connection during the gateway call. At 500 TPS with 500ms average gateway latency, a pool of 20 handles ~40 concurrent in-flight payments without exhaustion.

### Gateway integration — replace simulator

Replace `PaymentGateway.java` with your gateway SDK:
```java
// Braintree
result = gateway.transaction().sale(request);

// Stripe
PaymentIntent intent = PaymentIntent.create(params);

// Adyen
PaymentsResponse response = client.checkout().payments(request);
```

The `GatewayResult` record interface remains unchanged — only the implementation inside `charge()` and `refund()` changes.

---

## Project Structure

```
geico-billing-platform/
├── pom.xml
├── README.md
├── .gitignore
└── src/
    ├── main/
    │   ├── java/com/geico/billing/
    │   │   ├── BillingApplication.java
    │   │   ├── config/
    │   │   │   └── AppConfig.java
    │   │   ├── domain/
    │   │   │   ├── BillingEvent.java          (immutable audit record)
    │   │   │   ├── Invoice.java               (immutable once issued)
    │   │   │   ├── LedgerEntry.java           (NO setters — append-only)
    │   │   │   ├── Payment.java               (idempotency_key UNIQUE)
    │   │   │   ├── Policy.java
    │   │   │   ├── ReconciliationRun.java
    │   │   │   └── StateBillingRule.java
    │   │   ├── dto/
    │   │   │   ├── ApiResponse.java           (generic response envelope)
    │   │   │   └── Requests.java              (all request records)
    │   │   ├── enums/
    │   │   │   ├── BillingEventType.java
    │   │   │   ├── BillingFrequency.java      (getMonthsPerPeriod, getFractionOfAnnual)
    │   │   │   ├── EntryType.java
    │   │   │   ├── InvoiceStatus.java
    │   │   │   ├── PaymentMethod.java
    │   │   │   ├── PaymentStatus.java
    │   │   │   └── PolicyBillingStatus.java
    │   │   ├── exception/
    │   │   │   ├── BillingException.java
    │   │   │   ├── DuplicatePaymentException.java      (returns existing payment ID)
    │   │   │   ├── GlobalExceptionHandler.java
    │   │   │   ├── InvalidStateTransitionException.java
    │   │   │   └── ResourceNotFoundException.java
    │   │   ├── gateway/
    │   │   │   └── PaymentGateway.java        (replace with Braintree/Stripe SDK)
    │   │   ├── repository/
    │   │   │   ├── BillingEventRepository.java
    │   │   │   ├── InvoiceRepository.java
    │   │   │   ├── LedgerEntryRepository.java  (sum debits/credits via JPQL)
    │   │   │   ├── PaymentRepository.java      (findByIdempotencyKey)
    │   │   │   ├── PolicyRepository.java       (findExpiredGracePeriods)
    │   │   │   ├── ReconciliationRunRepository.java
    │   │   │   └── StateBillingRuleRepository.java
    │   │   ├── service/
    │   │   │   ├── EventBusService.java        (swap ApplicationEventPublisher → KafkaTemplate)
    │   │   │   ├── InvoiceService.java
    │   │   │   ├── LedgerService.java          (double-entry, append-only)
    │   │   │   ├── PaymentService.java         (5-step idempotency protocol)
    │   │   │   ├── PolicyOrchestrationService.java
    │   │   │   ├── PolicyService.java
    │   │   │   ├── ReconciliationService.java
    │   │   │   └── StateBillingRulesService.java
    │   │   ├── statemachine/
    │   │   │   └── PolicyBillingStateMachine.java  (table-driven, no if-else)
    │   │   └── controller/
    │   │       ├── InvoiceController.java
    │   │       ├── PaymentController.java
    │   │       ├── PolicyController.java
    │   │       └── ReconciliationController.java
    │   └── resources/
    │       ├── application.properties
    │       └── data.sql                        (16 state rules + 5 seed policies)
    └── test/
        ├── java/com/geico/billing/
        │   ├── integration/
        │   │   └── BillingIntegrationTest.java (12 end-to-end tests)
        │   ├── service/
        │   │   ├── InvoiceServiceTest.java
        │   │   ├── LedgerServiceTest.java
        │   │   ├── PaymentServiceTest.java
        │   │   ├── PolicyOrchestrationServiceTest.java
        │   │   └── ReconciliationServiceTest.java
        │   └── statemachine/
        │       └── PolicyBillingStateMachineTest.java  (15 transition tests)
        └── resources/
            └── application-test.properties
```

---

## Design Principles

These principles governed every decision in this codebase:

**Money is always stored in cents (integers), never floating-point.**  
`$120.00` → `120000`. Floating-point arithmetic on currency produces rounding errors that compound at scale.

**The ledger is the source of truth.**  
Policy balance is a derived value. If the policy balance and the ledger ever disagree, the ledger wins.

**Idempotency is not optional.**  
Any operation crossing a network boundary must be safe to retry indefinitely without side effects.

**State transitions are explicit and audited.**  
No code outside `PolicyOrchestrationService` calls `policy.setBillingStatus()` directly. Every transition goes through the state machine and is recorded as an event.

**Configuration over code for regulatory rules.**  
Grace periods, late fees, reinstatement windows live in the database. A regulatory change is a data migration, not a code deployment.

**The ledger is never edited.**  
`LedgerEntry` has no setters. No `UPDATE` or `DELETE` is ever issued against `ledger_entries`. Corrections create new offsetting entries. This is non-negotiable for regulatory compliance.

---

*Demonstrates production billing architecture patterns: idempotency, double-entry ledger, table-driven state machine, event-driven orchestration, per-state regulatory configuration, and automated nightly reconciliation.*
