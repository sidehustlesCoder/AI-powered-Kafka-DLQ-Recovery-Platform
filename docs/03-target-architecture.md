# 03 — Target Architecture

## 1. Guiding principles

1. **Deterministic first, AI second.** Grouping, policy checks, approval validation and replay are plain,
   tested C#. The LLM *explains* and *recommends*; it never decides alone and never touches Kafka.
2. **The database is the system of record for recovery.** Once a DLQ record is ingested, its key, value
   and headers live in PostgreSQL. Kafka retention can expire without losing recoverability.
3. **At-least-once everywhere, idempotent everywhere.** Every step can crash and be re-run. Uniqueness
   constraints and state machines, not "hoping it ran once", make re-runs safe.
4. **Least privilege by construction.** Each process gets only the capabilities it needs. Write operations
   require a server-validated approval id, never parameters supplied by an agent.
5. **Modular monolith per process.** Logical agents are classes behind interfaces in one orchestrator
   process, not microservices.

## 2. Component view

```mermaid
flowchart TB
  subgraph kafka["Kafka cluster (existing)"]
    ORD["orders"]
    DLQ["orders.dlq"]
  end

  CONS["KafkaLab.Consumer (existing, enhanced)\ngroup: payments"]
  PROD["KafkaLab.Producer (existing)"]

  subgraph mcp["KafkaLab.McpServer (ASP.NET Core, MCP Streamable HTTP)"]
    RT["Read tools (investigator scope)"]
    WT["Recovery tools (executor scope)"]
    REC["KafkaLab.Recovery engine\n(replay, discard, ledger)"]
  end

  subgraph agent["KafkaLab.Agent (Worker host)"]
    ORCH["Workflow orchestrator\n(durable state machine)"]
    INV["DLQ Investigator"]
    GRP["Failure Grouping (deterministic)"]
    RCA["Root Cause Analysis (LLM)"]
    PLAN["Recovery Planner (rules + LLM advice)"]
    HAC["Human Approval Coordinator"]
    EXE["Recovery Execution Coordinator"]
    VER["Recovery Verification"]
  end

  subgraph api["KafkaLab.Approval.Api (ASP.NET Core + Razor Pages + Swagger)"]
    UI["Engineer dashboard"]
    AAPI["Approval REST API"]
  end

  PG[("PostgreSQL")]
  OLL["Ollama (local LLM)"]
  OTEL["OTel collector / Aspire dashboard"]

  PROD --> ORD --> CONS
  CONS -->|"failures"| DLQ
  CONS -->|"processing ledger"| PG
  RT -->|"read, own group"| DLQ
  RT -->|"AdminClient: configs, lag"| kafka
  REC -->|"replay publish"| ORD
  REC --> PG
  ORCH -->|"MCP client"| RT
  EXE -->|"MCP client, approvalId only"| WT
  WT --> REC
  RCA -->|"evidence doc only"| OLL
  agent --> PG
  api --> PG
  UI --- AAPI
  mcp -.-> OTEL
  agent -.-> OTEL
  api -.-> OTEL
```

## 3. Projects and responsibilities

| Project | Kind | Responsibility | References |
|---|---|---|---|
| KafkaLab.Shared *(existing)* | classlib | Kafka-level contracts: topic names, header names (DLQ + new replay/identity headers), `OrderPlaced`, parser, classifier | — |
| **KafkaLab.Domain** *(new, proposed addition)* | classlib, no infra deps | Entities (Incident, DlqMessage, Approval, ReplayLedgerEntry…), state machines, `FailureFingerprinter`, message normaliser, recovery policy rules, approval validation rules, scope hashing | Shared |
| **KafkaLab.Infrastructure** | classlib | EF Core `RecoveryDbContext` + migrations, repositories, Kafka client factories, Ollama/`IChatClient` registration, OTel setup, options validation | Domain, Shared |
| **KafkaLab.Recovery** | classlib | Replay/discard engine, replay ledger processor, pre-replay validation, crash-recovery sweeper | Domain, Infrastructure |
| **KafkaLab.McpServer** | ASP.NET Core | MCP tools over Streamable HTTP; hosts Recovery engine for execution tools | Recovery, Infrastructure |
| **KafkaLab.Agent** | Worker (`IHost`) | Orchestrator + 7 logical agents; MCP client; LLM client | Domain, Infrastructure |
| **KafkaLab.Approval.Api** | ASP.NET Core | REST API + Razor Pages dashboard; authN/Z; approvals | Domain, Infrastructure |
| KafkaLab.Producer / Consumer *(existing)* | console | Enhanced: failure simulator, header propagation, durable processing ledger (opt-in) | Shared (+Infrastructure for ledger) |

> **Why add `KafkaLab.Domain`?** The brief requires business logic independent of Kafka and LLM
> infrastructure. Putting fingerprinting, state machines and approval rules in a dependency-free
> project lets every agent, the API and the MCP server share one tested implementation, and keeps
> EF Core out of unit tests. This is the only structural deviation from the suggested layout.

Tests: `KafkaLab.Tests` (existing), `KafkaLab.McpServer.Tests`, `KafkaLab.Agent.Tests`,
`KafkaLab.Recovery.Tests`. Integration tests are tagged `[Trait("Category","Integration")]` and run
against the existing Docker Compose cluster plus PostgreSQL.

## 4. Data model (PostgreSQL)

```mermaid
erDiagram
  DLQ_MESSAGE {
    string failure_id PK "sha256(source topic|partition|offset)"
    string dlq_topic
    int dlq_partition
    long dlq_offset
    string kafka_key
    bytes payload "original value, the recovery source"
    jsonb headers "all headers incl. original"
    string error_type
    string error_message_raw
    string error_message_normalized
    string source_topic
    int source_partition
    long source_offset
    int retry_count
    timestamptz failed_at
    string consumer_group
    string fingerprint
    string lineage_root_id "first failure in a replay chain"
    int replay_generation
    string status "New|Grouped|Replayed|Discarded|Recovered"
  }
  INCIDENT {
    string id PK "INC-000123"
    string fingerprint UK "per open incident"
    string status
    int version "optimistic concurrency"
    int message_count
    timestamptz first_seen
    timestamptz last_seen
  }
  INCIDENT_MESSAGE {
    string incident_id FK
    string failure_id FK
  }
  EVIDENCE {
    guid id PK
    string incident_id FK
    string kind "TopicConfig|Lag|Stats|Sample|OriginalMessage"
    jsonb data
    string source_tool
    timestamptz collected_at
    bool available
  }
  AI_ANALYSIS {
    guid id PK
    string incident_id FK
    string prompt_version
    string model
    string evidence_hash
    jsonb request
    jsonb raw_response
    jsonb parsed
    string validation_result
    int latency_ms
  }
  RECOMMENDATION {
    guid id PK
    string incident_id FK
    int incident_version
    string action "REPLAY|DISCARD|ESCALATE"
    string decided_by "Policy|LLM+Policy"
    string risk_level
    string scope_hash
  }
  APPROVAL {
    guid id PK
    string incident_id FK
    int incident_version
    string action
    string scope_hash
    string approver_id
    string decision "Approved|Rejected|Escalated"
    string comment
    timestamptz expires_at
    timestamptz consumed_at
  }
  REPLAY_EXECUTION {
    guid id PK
    guid approval_id FK
    string status
    int total
    int published
    int failed
  }
  REPLAY_LEDGER {
    guid execution_id FK
    string failure_id FK
    string state "Pending|Publishing|Published|Failed|Skipped"
    int attempt
    int dest_partition
    long dest_offset
  }
  VERIFICATION {
    guid id PK
    guid execution_id FK
    string status
    jsonb report
  }
  AUDIT_EVENT {
    long id PK
    string actor
    string action
    string entity
    jsonb data
    timestamptz at
  }
  PROCESSED_ORDER {
    string idempotency_key PK
    string order_id
    string replay_execution_id
    timestamptz processed_at
  }
  DLQ_MESSAGE ||--o{ INCIDENT_MESSAGE : ""
  INCIDENT ||--o{ INCIDENT_MESSAGE : ""
  INCIDENT ||--o{ EVIDENCE : ""
  INCIDENT ||--o{ AI_ANALYSIS : ""
  INCIDENT ||--o{ RECOMMENDATION : ""
  INCIDENT ||--o{ APPROVAL : ""
  APPROVAL ||--o| REPLAY_EXECUTION : ""
  REPLAY_EXECUTION ||--o{ REPLAY_LEDGER : ""
  REPLAY_EXECUTION ||--o| VERIFICATION : ""
```

Key constraints: `UNIQUE(dlq_message.failure_id)`, `UNIQUE(replay_ledger.failure_id) WHERE state IN
('Publishing','Published')` per lineage generation, `UNIQUE(approval.id) WHERE consumed_at IS NOT NULL`
(single use), `UNIQUE(processed_order.idempotency_key)`.

## 5. MCP server design

**Transport:** Streamable HTTP via `ModelContextProtocol.AspNetCore`, so the server can be deployed and
secured independently (bearer token per caller) instead of being a child process of the agent.
Exact package version is verified against nuget.org at the start of Phase 2.

**Two scopes, enforced server-side by the caller's token:**

| Scope | Caller | Tools |
|---|---|---|
| `dlq.read` | Agent investigator path | `get_dlq_messages`, `ack_dlq_messages`, `get_original_message`, `get_message_headers`, `get_topic_config`, `get_consumer_lag`, `get_recent_failure_statistics`, `get_dlq_group_details` |
| `recovery.execute` | Agent execution coordinator (deterministic code, never the LLM) | `replay_dlq_messages(approvalId)`, `discard_dlq_messages(approvalId)`, `get_replay_status`, `get_recovery_execution_details` |

Rules:
- Write tools accept **only an approval id**. Incident, action and message scope are loaded from the DB
  and re-validated (§8). Nothing the caller says about scope is trusted.
- No generic "produce to topic", "delete records", "alter config" or shell tool exists.
- All inputs validated (bounded `maxMessages` ≤ 500, topic allow-list = `orders`, `orders.dlq`).

**DLQ reading with a dedicated group:** `get_dlq_messages` uses group `dlq-investigator` with
`Assign` (no subscription/rebalancing), starting at that group's committed offsets, and returns at most
N records plus a cursor. The agent persists them, then calls `ack_dlq_messages(cursor)` which commits the
investigation group's offsets. Crash between read and ack ⇒ re-read ⇒ `failure_id` uniqueness dedupes.
The production `payments` group is never touched.

`get_original_message` assigns to `source-topic/partition` and seeks to `source-offset` with a
short-lived, group-less consumer; returns `available=false` with the reason if the offset is below the
log start offset (retention).

## 6. Agent workflow

```mermaid
stateDiagram-v2
  [*] --> Open: new fingerprint seen
  Open --> Investigating: evidence collection
  Investigating --> Analyzed: RCA validated or skipped
  Analyzed --> AwaitingApproval: recommendation persisted
  AwaitingApproval --> Approved: human approves
  AwaitingApproval --> Rejected: human rejects
  AwaitingApproval --> Escalated: human escalates
  Approved --> Executing
  Executing --> Verifying: ledger all terminal
  Verifying --> Completed
  Verifying --> PartiallyCompleted
  Verifying --> Failed
  Verifying --> VerificationPending: consumer not done yet
  VerificationPending --> Verifying: re-check
  Open --> Open: more messages join (version++)
  AwaitingApproval --> Investigating: scope changed (new messages), approval invalidated
```

The orchestrator is a `BackgroundService` that polls incidents whose state needs work, claiming them with
`SELECT … FOR UPDATE SKIP LOCKED` and a lease timeout. Every transition is a DB transaction. A crashed
orchestrator loses only the lease; another instance (or the restarted one) resumes from the persisted
state. No external workflow engine (Temporal/Durable Task) initially; documented as a scaling option.

**LLM usage pattern:** the orchestrator collects evidence by calling MCP read tools deterministically, builds
an evidence document, and asks the LLM for structured JSON. The LLM is **not** given tool access in the
initial design (see decision A1).

Fingerprint (deterministic):
```
fingerprint = sha256(
  source_topic | consumer_group | error_type(_full) | normalize(error_message)
  | payload_shape   // "invalid-json" | json key-set signature | validation rule id
  | stack_hash?     // when header present
)
```

## 7. Recovery planner policy (rules override AI)

| Condition | Allowed actions | Default |
|---|---|---|
| Classified Permanent + payload still fails `OrderParser` | ESCALATE, DISCARD (human, reason mandatory) | ESCALATE |
| Transient/infra error type, payload passes validation | REPLAY, ESCALATE | REPLAY |
| Unknown error type | ESCALATE (REPLAY only with explicit human override) | ESCALATE |
| LLM confidence < threshold (default 0.7) or validation failed | as rules above, marked "AI inconclusive" | ESCALATE |
| Lineage replay generation ≥ max (default 2) | ESCALATE only | ESCALATE |

LLM output can only *narrow* to an allowed action; it can never widen the allowed set.
Every recommendation, AI or not, requires human approval.

## 8. Approval and replay safety

Approval validation (Approval API on write, recovery engine again on execution):
1. Authenticated principal with role `Approver` (`DiscardApprover` for DISCARD). Service identities (agent) cannot approve.
2. `approval.incident_version == incident.version` (scope hasn't changed since review).
3. `approval.scope_hash == sha256(sorted failure_ids)` recomputed from DB.
4. Not expired (default 24h), not already consumed, action matches recommendation's allowed set.
5. Approval consumed atomically when the execution row is created.

Replay execution:

```mermaid
sequenceDiagram
  participant EXE as Execution Coordinator (Agent)
  participant MCP as McpServer (recovery.execute)
  participant DB as PostgreSQL
  participant K as orders
  EXE->>MCP: replay_dlq_messages(approvalId)
  MCP->>DB: validate approval, consume it, create execution + ledger rows (Pending) [tx]
  MCP-->>EXE: executionId (async)
  loop bounded batches, rate limited
    MCP->>DB: mark batch Publishing [tx]
    MCP->>K: produce key + payload + original headers + replay-* headers (acks=all, idempotent)
    K-->>MCP: partition/offset
    MCP->>DB: mark Published (dest partition/offset) [tx]
  end
  EXE->>MCP: get_replay_status(executionId)
```

Crash scenarios:

| Crash point | State after restart | Behaviour |
|---|---|---|
| Before ledger rows committed | Approval unconsumed | Agent retries tool call; same approval valid. |
| After Pending, before publish | Rows `Pending` | Sweeper resumes them. |
| After Kafka ack, before `Published` written | Rows `Publishing` | Sweeper re-publishes (attempt+1). **Duplicate on Kafka possible** → absorbed by the consumer's durable processing ledger keyed by `IdempotencyKey`. This is the at-least-once trade-off, made explicit. |
| Broker unavailable | Produce fails | Row back to `Pending` with backoff; after N attempts `Failed`; execution `PartiallyCompleted`. |

A second approval for the same failures cannot cause a second replay: the ledger's unique constraint per
(failure_id, generation) rejects it unless the failure re-entered the DLQ as a new generation.

Replay headers: original headers + `replayed-from-topic`, `replayed-from-partition`, `replayed-from-offset`,
`replay-incident-id`, `replay-execution-id`, `replayed-at`, `replay-attempt`, `failure-id`, `traceparent`.

**Discard** = DB status `Discarded` + audit event (Kafka records cannot be deleted individually; the DLQ
record ages out by retention). Optional archive to `orders.dlq.discarded` (decision R3).

## 9. Verification

For each replayed `failure_id`, the verifier checks, with time bounds:
1. Ledger says Published (dest partition/offset present).
2. `payments` group committed offset on dest partition > dest offset (consumed).
3. `processed_order` contains the payload's `IdempotencyKey` (business completed).
4. No new DLQ record whose `replay-execution-id` header equals this execution (no re-failure).
5. DLQ intake rate for the incident's fingerprint after replay vs before.

Status: all 3 ✓ → COMPLETED; mix → PARTIALLY_COMPLETED; none processed → FAILED; consumer still behind
→ VERIFICATION_PENDING (re-checked until a deadline, then FAILED or ESCALATED).

## 10. Cross-cutting

- **Security:** JWT bearer (dev tokens via `dotnet user-jwts`, OIDC-ready) for Approval API and MCP server;
  roles `Viewer`, `Approver`, `DiscardApprover`, service roles `svc-investigator`, `svc-executor`.
  Secrets via env vars/user-secrets. Kafka SASL/SCRAM + ACLs as an opt-in compose profile in Phase 9.
- **Observability:** Serilog (structured, console + optional Seq), OpenTelemetry traces/metrics (OTLP →
  Aspire dashboard container), manual `traceparent` propagation in Kafka headers, health checks
  (`/health/live`, `/health/ready` with Kafka + Postgres + Ollama checks). Correlation ids:
  `incidentId`, `executionId`, `failureId` in log scopes.
- **Scalability:** bounded batches, `Channel<T>` with bounded capacity for back-pressure, per-execution
  replay rate limit, partition-ordered publishing, SKIP LOCKED work claiming for multiple agent instances.
- **AI governance:** prompt templates versioned in source (`prompts/rca.v1.md`) and recorded per analysis;
  full request/response persisted; evidence hash links analysis → evidence; JSON schema enforced via
  Ollama structured outputs + server-side validation; confidence threshold; no tools for the LLM.

## 11. Decisions requiring your input

| Id | Decision | Recommendation | Alternatives |
|---|---|---|---|
| A1 | Does the LLM call MCP tools itself? | **No** (initially). Deterministic evidence collection, LLM analyses a document. Small local models are unreliable tool callers, and governance is simpler. Read-only tool calling can be added later. | LLM tool-calling loop over read tools only. |
| A2 | MCP transport | **Streamable HTTP** (independent deploy, bearer auth). | stdio (agent spawns server). |
| A3 | Add `KafkaLab.Domain` project | **Yes** | Put domain into Recovery/Shared. |
| R1 | Replay destination | **Original topic `orders`** (as specified), with replay headers so other groups *can* filter. | Per-group replay topic (`orders.replay.payments`) avoiding side effects on other consumer groups. |
| R2 | Consumer durable processing ledger (changes existing consumer) | **Yes, opt-in via config** (needed for verification and duplicate replay safety). | Keep in-memory; verification limited to offsets. |
| R3 | Discard archive topic | DB-only discard + audit. | Also publish to `orders.dlq.discarded`. |
| U1 | Dashboard tech | **Razor Pages** inside Approval.Api (one process, same auth, no Node toolchain). | React SPA. |
| L1 | Ollama hosting | **Native Windows Ollama** (GPU access, faster) with `llama3.1:8b` or `qwen2.5:7b`; container as fallback. | Ollama container (CPU-only on most Windows setups → slow). |
| W1 | Workflow engine | **DB state machine + SKIP LOCKED** | Temporal / Durable Task. |
