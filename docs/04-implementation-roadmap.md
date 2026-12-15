# 04 — Implementation Roadmap

Each phase is independently buildable, testable and demonstrable. A phase is **done** only when its exit
criteria have been verified against the real Docker Compose environment (not simulated).
Every phase delivers: architecture notes, sequence diagram, file changes, code, config, unit tests,
integration-test instructions, expected output, troubleshooting, and doc updates.

```mermaid
flowchart LR
  P1["1 Analysis (this)"] --> P2["2 MCP read tools\n+ Postgres + consumer enrichment"]
  P2 --> P3["3 Grouping engine"]
  P3 --> P4["4 LLM RCA"]
  P4 --> P5["5 Recovery planner"]
  P5 --> P6["6 Approval API + dashboard"]
  P6 --> P7["7 Recovery engine"]
  P7 --> P8["8 Verification"]
  P8 --> P9["9 Production readiness"]
```

## Phase 1 — Repository analysis and architecture ✅ (awaiting approval)
Deliverables: docs 01–04. No code changes.

## Phase 2 — Foundations + Kafka MCP Server (read tools)
Split into three reviewable steps:

**2a. Infrastructure foundation**
- `docker-compose.yml`: add `postgres:16.x` (pinned, healthcheck, volume), optional `aspire-dashboard`.
- `KafkaLab.Domain`, `KafkaLab.Infrastructure` (EF Core 8 + Npgsql, `RecoveryDbContext`, first migration:
  `dlq_message`, `audit_event`), options validation (`ValidateOnStart`).

**2b. Consumer / producer enrichment (minimal, behaviour-preserving)**
- Consumer copies inbound headers into DLQ records; adds `failure-id`, `source-timestamp`,
  `error-type-full`, `app-version`, `consumer-host`.
- Failure simulator: `DatabaseTimeoutException` outage window (toggle via config/env), downstream timeout.
- Producer `--poison-kinds json,negative,missing-customer`.
- Replace `Thread.Sleep` with `await Task.Delay`. Existing tests stay green; README experiments still work.

**2c. KafkaLab.McpServer**
- Verify current `ModelContextProtocol` / `ModelContextProtocol.AspNetCore` versions and APIs on nuget.org/GitHub first.
- Tools: `get_dlq_messages`, `ack_dlq_messages`, `get_original_message`, `get_topic_config`, `get_consumer_lag`.
- Bounded batches, allow-listed topics, dedicated `dlq-investigator` group via `Assign`.
- Tests: unit (header → `DlqMessageDto` mapping, failure id, input validation); integration (seed DLQ via
  producer+consumer, call tools through a real MCP client, assert `payments` offsets unchanged).

Exit: tools callable from an MCP client (test + MCP Inspector), production group offsets provably untouched,
`get_original_message` reports retention-expired messages as unavailable.

## Phase 3 — Deterministic grouping engine
- Message normaliser, payload-shape classifier, `FailureFingerprinter` (Domain).
- DLQ ingestion step in Agent: get → persist (`failure_id` unique) → ack.
- Incident creation/merge with optimistic concurrency, `incident_message` references.
- Tools: `get_message_headers`, `get_recent_failure_statistics`, `get_dlq_group_details`.
- Test: generate ≥ 500 DLQ messages across ≥ 4 failure kinds (DB timeout outage, missing customer,
  invalid JSON, negative amount). Assert group count, per-group counts = generated counts, zero lost references,
  re-ingestion produces no duplicates.

## Phase 4 — AI root cause analysis
- `IChatClient` abstraction (Microsoft.Extensions.AI) with Ollama implementation; provider via config.
- Versioned prompt `prompts/rca.v1.md`, evidence document builder (bounded samples, PII-safe truncation).
- Structured output: JSON schema passed to Ollama + `RcaResult` validation (enum values, confidence range,
  evidence non-empty, references only to provided evidence ids).
- Timeout, retry with backoff, invalid-JSON repair attempt (1x) then `Inconclusive`.
- `ai_analysis` persistence with prompt version, model, evidence hash, latency.
- Tests: validator unit tests with canned good/bad responses; integration with real Ollama on 3 scenarios
  (transient, permanent, unknown). Results reported honestly, including misclassifications.

## Phase 5 — Recovery planner
- Policy rules (doc 03 §7) in Domain; LLM can only narrow allowed actions.
- `recommendation` persistence bound to incident version + scope hash.
- Tests: rule matrix (table-driven), "LLM says DISCARD with 0.99 confidence" ⇒ still requires approval,
  "LLM says REPLAY for invalid JSON" ⇒ rejected by policy.
- Architecture test: Agent's RCA/Planner assemblies have no reference path to Kafka producer types.

## Phase 6 — Human approval
- `KafkaLab.Approval.Api`: JWT auth, roles, endpoints (list/get incident, approve/reject/escalate/comment),
  Swagger, Razor Pages dashboard.
- Server-side validation (doc 03 §8), expiry, single use, audit events.
- Tests: WebApplicationFactory integration tests for authZ (viewer cannot approve, agent identity cannot
  approve, stale version rejected, expired rejected, discard needs DiscardApprover + comment).

## Phase 7 — Recovery engine
- `KafkaLab.Recovery`: execution creation, ledger state machine, batch publisher, sweeper for
  `Pending`/stale `Publishing`, discard.
- MCP execute tools: `replay_dlq_messages`, `discard_dlq_messages`, `get_replay_status`,
  `get_recovery_execution_details`.
- Consumer durable processing ledger (opt-in) for downstream idempotency.
- Tests: duplicate approval, double tool invocation, kill MCP server mid-replay and restart (process-level
  test), broker stop during replay (partial failure), replay of already-replayed failure rejected.

## Phase 8 — Recovery verification
- Verification agent (doc 03 §9), report generation (JSON + dashboard view), re-check scheduling.
- End-to-end demo: outage → DLQ → incident → RCA → approve replay → outage over → replay → COMPLETED;
  plus a PARTIALLY_COMPLETED scenario.

## Phase 9 — Production readiness
- OpenTelemetry traces/metrics across producer → consumer → DLQ → agent → MCP → replay; dashboards.
- Health checks, rate limits, Polly resilience, graceful shutdown.
- Kafka SASL/SCRAM + ACLs compose profile with least-privilege principals.
- Dockerfiles + compose profile running the whole platform.
- Failure simulation suite, `08-deployment-guide.md`, docs 05–07 finalised.

## Risks

| Risk | Mitigation |
|---|---|
| Local LLM quality/latency on the available hardware | Structured outputs + policy override + "Inconclusive" path; model configurable; measure in Phase 4 before relying on it. |
| MCP .NET SDK API churn | Verify version and APIs at Phase 2 start; isolate SDK usage in thin tool classes. |
| Replays duplicate business effects | Durable processing ledger (R2); explicit at-least-once documentation. |
| Replays affect other consumer groups of `orders` | Decision R1; replay headers allow filtering. |
| Infinite replay loops | Header propagation (2b) + lineage generation limit. |
| Scope creep | Phase gates with your approval between phases. |
| Docker on this machine requires running outside the sandbox / explicit PATH | Scripts already handle PATH; noted in deployment guide. |
