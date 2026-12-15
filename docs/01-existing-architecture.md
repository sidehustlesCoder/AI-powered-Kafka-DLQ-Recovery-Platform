# 01 — Existing Architecture (as-is, 2026-12-15)

This document describes what the KafkaLab repository contains **today**, based on a full inspection of
every source, config, script and test file. Nothing in this document is aspirational.

## 1. Repository inventory

```
KafkaLab/
├── docker-compose.yml          3 KRaft nodes + kafka-init (topic creation) + kafka-ui
├── Directory.Build.props       net8.0, Nullable, ImplicitUsings, TreatWarningsAsErrors, C# 12
├── global.json                 SDK 8.0.428 (rollForward latestFeature)
├── KafkaLab.sln
├── README.md                   6 documented experiments with real output
├── scripts/                    PowerShell helpers that docker-exec Kafka CLI tools inside kafka-1
│   ├── _common.ps1             PATH fix for Docker + Invoke-Kafka helper (INTERNAL bootstrap)
│   ├── describe-topics.ps1     kafka-topics --describe for both topics
│   ├── leaders.ps1             compact partition->leader view
│   ├── broker.ps1              docker stop/start kafka-N
│   ├── read-dlq.ps1            console consumer on orders.dlq printing headers
│   └── consumer-lag.ps1        kafka-consumer-groups --describe
├── src/
│   ├── KafkaLab.Shared/        classlib: contracts, validation, classification, retry policy, config, logger
│   ├── KafkaLab.Producer/      console app (top-level statements)
│   └── KafkaLab.Consumer/      console app (top-level statements)
└── tests/
    └── KafkaLab.Tests/         xUnit, 23 tests, all against KafkaLab.Shared
```

| Project | Type | Key dependencies |
|---|---|---|
| KafkaLab.Shared | classlib | Microsoft.Extensions.Configuration (+Json, EnvVars, CommandLine, Binder) 8.0.x |
| KafkaLab.Producer | exe | Confluent.Kafka 2.6.1, Shared |
| KafkaLab.Consumer | exe | Confluent.Kafka 2.6.1, Shared |
| KafkaLab.Tests | xUnit | xunit 2.5.3, Shared |

There is **no** dependency injection container, no hosting model (`IHost`), no
`Microsoft.Extensions.Logging`, no database, no HTTP surface and no Dockerfile for the .NET apps.

## 2. Infrastructure (docker-compose.yml)

```mermaid
flowchart LR
  subgraph host["Windows host"]
    P["KafkaLab.Producer"]
    C["KafkaLab.Consumer (group: payments)"]
  end
  subgraph docker["Docker network kafkalab_default"]
    K1["kafka-1 (broker+controller)\nINTERNAL kafka-1:19092\nHOST localhost:9092"]
    K2["kafka-2 (broker+controller)\nHOST localhost:9094"]
    K3["kafka-3 (broker+controller)\nHOST localhost:9096"]
    INIT["kafka-init (one-shot)"]
    UI["kafka-ui :8080"]
  end
  P -->|"bootstrap localhost:9092,9094,9096"| K1
  C --> K2
  INIT -->|"create topics"| K1
  UI --> K3
  K1 <-->|"CONTROLLER :9093 (KRaft quorum)"| K2
  K2 <--> K3
```

| Setting | Value | Notes |
|---|---|---|
| Image | `apache/kafka:3.9.1` | pinned |
| Mode | KRaft combined (broker + controller on each node), 3 voters | no ZooKeeper |
| Listeners | `INTERNAL` 19092, `CONTROLLER` 9093, `HOST` 9092/9094/9096 | all PLAINTEXT |
| Security | none (no TLS, no SASL, no ACLs) | was explicitly out of scope |
| `auto.create.topics.enable` | false | topics created by `kafka-init` |
| Internal topics RF | 3, transaction log min ISR 2 | |
| Healthcheck | `kafka-broker-api-versions.sh` against INTERNAL | |
| Volumes | named volume per broker | `docker compose down -v` resets |

Topics:

| Topic | Partitions | RF | min.insync.replicas | retention |
|---|---|---|---|---|
| `orders` | 3 | 3 | 2 | 7 days |
| `orders.dlq` | 3 | 3 | 2 | 30 days |

## 3. Shared contracts (`KafkaLab.Shared`)

| File | Contents |
|---|---|
| [Topics.cs](file:///c:/Personal/Projects/KafkaLab/src/KafkaLab.Shared/Topics.cs) | `Topics.Orders`, `Topics.OrdersDlq`; `DlqHeaders` constants (8 header names) |
| [OrderPlaced.cs](file:///c:/Personal/Projects/KafkaLab/src/KafkaLab.Shared/OrderPlaced.cs) | `record OrderPlaced(OrderId, CustomerId, Amount, CreatedAt)`, web (camelCase) JSON options, `IdempotencyKey = orderId|createdAt.UtcTicks` (`[JsonIgnore]`) |
| [Processing.cs](file:///c:/Personal/Projects/KafkaLab/src/KafkaLab.Shared/Processing.cs) | `InvalidOrderException`, `TransientProcessingException`, `FailureKind`, `ErrorClassifier`, `OrderParser` (parse + validate), `RetryPolicy` |
| [LabSupport.cs](file:///c:/Personal/Projects/KafkaLab/src/KafkaLab.Shared/LabSupport.cs) | `KafkaSettings`, `LabConfig.Build` (json → env → CLI), `LabLog` (locked, coloured console writer) |

Error classification (`ErrorClassifier.Classify`):

| Exception | Kind |
|---|---|
| `JsonException`, `InvalidOrderException`, `ArgumentException` | Permanent |
| `TransientProcessingException` | Transient |
| anything else | Transient (default) |

Validation rules (`OrderParser.Validate`): orderId and customerId non-blank, amount > 0, createdAt set.

## 4. Message-processing flow

### 4.1 Producer
[Program.cs](file:///c:/Personal/Projects/KafkaLab/src/KafkaLab.Producer/Program.cs)

- Config: `acks=all`, `enable.idempotence=true`, `lz4`, `linger.ms=20`, `message.timeout.ms=30000`.
- Key = `order-NNN`, cycling over `--keys` distinct ids → deterministic key→partition mapping.
- `--poison-every K` alternates **invalid JSON** and **negative amount** payloads.
- Every delivery report is inspected; failures counted; exit code 1 if any failed. Flush on exit / Ctrl+C.
- No headers are written on produced messages (no correlation id, no trace context, no schema version).

### 4.2 Consumer
[Program.cs](file:///c:/Personal/Projects/KafkaLab/src/KafkaLab.Consumer/Program.cs)

```mermaid
sequenceDiagram
  participant K as orders (partition p)
  participant C as Consumer (payments)
  participant S as In-memory processed set
  participant D as orders.dlq
  K->>C: Consume() record (p, o)
  loop attempt 1..3
    C->>C: OrderParser.Parse (permanent errors thrown here)
    C->>S: seen IdempotencyKey?
    alt duplicate
      C->>K: Commit(o+1) "duplicate skipped"
    else
      C->>C: simulated work (Thread.Sleep) + random TransientProcessingException
      alt success
        C->>S: add key
        C->>K: Commit(o+1)
      else Transient and attempts left
        C->>C: await backoff 200ms, 400ms
      end
    end
  end
  alt Permanent or attempts exhausted
    C->>D: ProduceAsync(same key, same value, 8 headers) acks=all
    alt DLQ ack
      C->>K: Commit(o+1)
    else DLQ failed
      C->>C: Seek(p, o), wait 2s (no commit)
    end
  end
```

Key properties (verified by experiments in README):

- `EnableAutoCommit=false`, `AutoOffsetReset=Earliest`; synchronous `Commit(cr)` per message (line 172).
- Rebalance handlers log assigned / revoked / lost partitions.
- Retries are **in-line**: the partition is blocked during backoff.
- DLQ write uses a dedicated idempotent producer with `acks=all`.
- If the DLQ write fails the offset is not committed and the consumer seeks back (line 142).
- Idempotency: in-memory `HashSet<string>` (line 68), lost on restart, not shared across instances.
- Graceful shutdown: `consumer.Close()` (LeaveGroup) then DLQ producer flush.

### 4.3 DLQ record format (as produced today)

| Part | Content |
|---|---|
| Key | original key (orderId) |
| Value | original value bytes, unchanged (may be invalid JSON) |
| `error-message` | `Exception.Message` (raw, may contain positions/values) |
| `error-type` | `Exception.GetType().Name` (short name, no namespace) |
| `source-topic` / `source-partition` / `source-offset` | coordinates of the failed record |
| `retry-count` | retries actually performed (`attempts - 1`, 0 for permanent) |
| `failed-at` | ISO-8601 UTC |
| `consumer-group` | group id of the failing consumer |

Not included: original record headers, original timestamp, stack trace, consumer instance/host,
application version, a unique failure id, trace context, payload schema version.

## 5. Tests
[ProcessingTests.cs](file:///c:/Personal/Projects/KafkaLab/tests/KafkaLab.Tests/ProcessingTests.cs) — 23 passing unit
tests: parser/validator, classifier (permanent / transient / unknown-default), backoff doubling,
retry-exhaustion. No integration tests, no Kafka-dependent tests.

## 6. Operational tooling
PowerShell scripts executing Kafka CLI tools inside `kafka-1`. Kafka UI on :8080. No metrics, no
tracing, no health endpoints for the .NET apps.
