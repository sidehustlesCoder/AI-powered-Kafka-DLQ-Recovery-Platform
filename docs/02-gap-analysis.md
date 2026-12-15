# 02 — Gap Analysis

Each gap lists **what exists**, **why it blocks the DLQ recovery platform**, and **the proposed fix**.
Severity: **B** = blocker for the target platform, **H** = high (production risk), **M** = medium, **L** = low.

## 1. Reusable as-is

| Component | Reuse in target |
|---|---|
| 3-broker KRaft cluster, topics, healthchecks | Unchanged foundation. New topics/services added alongside. |
| `Topics`, `DlqHeaders` constants | Extended (replay + identity headers), never renamed (DLQ records already exist with these names). |
| `OrderPlaced`, `OrderParser` | Used by the recovery engine for *pre-replay validation* ("will this payload still fail?"). |
| `ErrorClassifier`, `FailureKind` | Seed for the deterministic recovery-policy rules and the LLM prompt's "known classification". |
| `RetryPolicy` | Reused for MCP/LLM/replay retry backoff (or replaced by Polly where richer policies are needed). |
| DLQ "commit only after DLQ ack" logic | Correct at-least-once pattern; kept. |
| Producer config (acks=all, idempotence) | Same config used by the replay publisher. |
| Scripts, Kafka UI | Kept for manual verification. |

## 2. Gaps in DLQ data (affect grouping, identity, verification)

| # | Gap | Sev | Impact | Proposed fix |
|---|---|---|---|---|
| D1 | No explicit stable failure id header | M | Identity must be derived. | Derive `failureId = SHA-256(source-topic|source-partition|source-offset)`. Already deterministic, so **no producer change is strictly required**; additionally write a `failure-id` header in the consumer for readability. Fallback for records missing headers: DLQ coordinates. |
| D2 | Duplicate DLQ records possible (consumer crash after DLQ ack, before commit) | M | Same failure appears twice in the DLQ. | `failureId` from source coordinates makes both records collapse to one in the DB (unique constraint). |
| D3 | `error-message` is raw (`'t' is an invalid start ... BytePositionInLine: 2`, `amount ... was -10.00`) | H | Naive grouping on raw text explodes into many groups. | Message normaliser (numbers, GUIDs, positions, quoted literals → placeholders) inside the fingerprint engine. |
| D4 | `error-type` is the short name only, no stack trace / failing component | M | Two different `InvalidOperationException`s merge. | Add optional `error-type-full`, `error-stack-hash` (hash of top N frames), `app-version`, `consumer-host` headers. Fingerprint uses them when present. |
| D5 | Original headers are not copied to the DLQ record | B | Replay lineage is lost: a replayed message that fails again looks like a brand-new failure, enabling **infinite replay loops**. | Consumer copies inbound headers (incl. `replay-*`) to the DLQ record. Recovery engine enforces max replay attempts per lineage. |
| D6 | Only two failure kinds can be simulated (bad JSON, negative amount) plus random transient | B (for testing) | Cannot demo "database outage → replay after recovery" or "missing customer id" groups. | Add a configurable failure simulator to the consumer: `DatabaseTimeoutException` during a toggleable outage window, `DownstreamUnavailableException`, missing-customer payloads from the producer (`--poison-kinds`). |
| D7 | Original record timestamp not recorded | L | Weaker time-window evidence. | Add `source-timestamp` header. |

## 3. Gaps in the consumer (affect safe replay and verification)

| # | Gap | Sev | Impact | Proposed fix |
|---|---|---|---|---|
| C1 | Idempotency set is in-memory | B | Replays after a consumer restart, or duplicate replays, re-execute business logic. Verification cannot prove "processed". | Durable **processing ledger** in PostgreSQL (`processed_orders` keyed by `IdempotencyKey`, insert-if-absent in the same unit of work as the business effect). Records `replay-execution-id` when present. |
| C2 | No business acknowledgement | B | "Kafka publish succeeded" ≠ "order recovered". | Verification agent queries the processing ledger by idempotency key / replay execution id. |
| C3 | Retries block the partition (in-line backoff, `Thread.Sleep` in processing) | M | Head-of-line blocking; long outages push everything into the DLQ quickly (actually desirable for this demo). | Keep for now (documented trade-off). Replace `Thread.Sleep` with `await Task.Delay`. Retry topics are a later option. |
| C4 | All logic in `Program.cs`, no DI/IHost/ILogger | M | Hard to test, can't add DB/OTel cleanly. | Refactor consumer into `IHost` worker + `OrderProcessor` + `DlqPublisher` classes. Behaviour and console output preserved. |
| C5 | Synchronous commit per message | L | Throughput only. | Keep; lab-scale. |
| C6 | No trace context propagation | M | Can't follow a message from produce → fail → DLQ → replay → reprocess. | W3C `traceparent` header written by producer, consumer and replay publisher. |

## 4. Missing platform capabilities

| # | Capability | Sev | Notes |
|---|---|---|---|
| P1 | Durable storage (incidents, references, evidence, analyses, approvals, ledger, audit) | B | None today. PostgreSQL + EF Core migrations. |
| P2 | Controlled Kafka access boundary (MCP server) | B | Today only humans with docker exec. |
| P3 | Durable DLQ ingestion / recovery source | B | DLQ retention is 30 days; `orders` is 7 days. Once ingested, the DB copy of key/value/headers becomes the recovery source of truth. |
| P4 | Deterministic grouping engine | B | |
| P5 | LLM integration with structured, validated output | B | |
| P6 | Recovery planner with policy rules overriding the LLM | B | |
| P7 | Approval API, dashboard, authN/Z | B | |
| P8 | Replay engine with durable ledger, crash recovery | B | |
| P9 | Verification | B | Depends on C1/C2. |
| P10 | Observability (OTel traces/metrics, health checks, correlation ids) | H | |
| P11 | Containerisation of .NET services | M | Needed for `docker compose up` end-to-end; dev can run on host. |

## 5. Security gaps

| # | Gap | Sev | Proposed fix |
|---|---|---|---|
| S1 | Kafka PLAINTEXT, no auth, no ACLs → any client can read/write/delete anything | H | Phase 9: SASL/SCRAM listener + ACLs: MCP server principal may READ `orders.dlq` (own investigation group), WRITE `orders` (replay), DESCRIBE configs/groups; nothing else. Kept optional via compose profile because it complicates the learning setup. Until then documented as a known limitation. |
| S2 | No secrets management | M | User secrets / env vars; `.env` already git-ignored. No secrets in appsettings. |
| S3 | LLM must not reach Kafka or credentials | B | Architectural: LLM is called with an evidence document only; it has no tools that write. See target architecture §5. |

## 6. Production-readiness notes about existing code (not blockers)

- `ErrorClassifier` defaults unknown exceptions to *transient*. Good for availability, but means
  defects (e.g. `NullReferenceException`) burn 3 retries and arrive with `retry-count=2`; the grouping
  engine must not equate "retried" with "transient".
- Replays into `orders` are seen by **every** consumer group of `orders` (e.g. a future `analytics`
  group would double count). See decision R1 in the target architecture.
- Replayed messages are appended at the end of the partition, so per-key ordering relative to newer
  events of the same key is lost. Acceptable for `OrderPlaced` (creation event); must be re-evaluated per event type.
- README experiment 5 still shows a DLQ payload containing `idempotencyKey`, captured before that field
  was excluded from serialisation. Re-capture in Phase 2.
- The `apache/kafka` CLI tools work fine in-container; host has no Kafka CLI. The MCP server will use
  `IAdminClient` instead of shelling out (no command execution anywhere).
