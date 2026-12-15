# Kafka Learning Lab (C# / .NET 8 + Docker, KRaft)

A small, runnable lab to *watch* Kafka work: topics, partitions, brokers, leaders/followers,
consumer groups, offsets, retries and a dead-letter queue (DLQ). It is a learning tool, not production code.

```
docker-compose.yml            3-broker KRaft cluster (apache/kafka:3.9.1), topic init, Kafka UI, PostgreSQL 16.8
docs/                         architecture, gap analysis, roadmap, MCP tools reference
src/KafkaLab.Shared           topic names, header names, OrderPlaced model, validation, error classification, retry policy
src/KafkaLab.Domain           dependency-free domain entities (DlqMessageRecord, IncidentRecord, AuditEventRecord) & FailureFingerprinter
src/KafkaLab.Infrastructure   EF Core 8 + Npgsql RecoveryDbContext, migrations, KafkaClientFactory, options validation
src/KafkaLab.McpServer        ASP.NET Core Streamable HTTP MCP server (read-only Kafka & DLQ investigation tools)
src/KafkaLab.Agent            worker host: DLQ ingestion via MCP + deterministic failure grouping into Incidents
src/KafkaLab.Producer         console producer (CLI flags below)
src/KafkaLab.Consumer         console consumer: manual commits, retries, DLQ enrichment, failure simulation
tests/KafkaLab.Tests          xUnit unit tests (validation, permanent-vs-transient, backoff)
tests/KafkaLab.McpServer.Tests unit + live integration tests for the MCP server
tests/KafkaLab.Agent.Tests    fingerprinting unit tests + 520-message PostgreSQL grouping scale test
scripts/*.ps1                 helpers for the experiments (PowerShell, run from the repo root)
```

## Prerequisites
- Docker Desktop (running), .NET 8 SDK (`global.json` pins 8.0.x).
- Commands below are PowerShell, run from the repo root. If `docker` is not on your PATH, add
  `C:\Program Files\Docker\Docker\resources\bin`.

## Cluster layout

| Node    | Roles             | Host port (your .NET apps) | Internal (inside Docker) |
|---------|-------------------|----------------------------|--------------------------|
| kafka-1 | broker+controller | `localhost:9092`           | `kafka-1:19092`          |
| kafka-2 | broker+controller | `localhost:9094`           | `kafka-2:19092`          |
| kafka-3 | broker+controller | `localhost:9096`           | `kafka-3:19092`          |

**Bootstrap servers for host apps:** `localhost:9092,localhost:9094,localhost:9096`
(configured in each app's `appsettings.json`; override with env var `Kafka__BootstrapServers`).

Why three listeners per broker? A client only uses the bootstrap address to fetch metadata, then talks
**directly to each partition leader at its advertised address**. So the `HOST` listener advertises
`localhost:<unique port>` (reachable from Windows), while the `INTERNAL` listener advertises
`kafka-N:19092` (reachable between containers). `CONTROLLER` (9093) carries only KRaft quorum traffic.

Kafka UI: http://localhost:8080

## Build and test
```powershell
dotnet build
dotnet test --filter "Category!=Integration"   # unit tests only (no Docker needed)
dotnet test                                     # unit + live integration tests (requires Docker running)
```

## CLI reference
```powershell
# Producer
dotnet run --project src/KafkaLab.Producer -- --count 20 --keys 5 --rate-per-sec 5 --poison-every 0 --poison-kinds json,negative
# Consumer (also: env Consumer__GroupId, Consumer__TransientFailureRate, Consumer__SimulateDbOutage ...)
dotnet run --project src/KafkaLab.Consumer -- --group payments --transient-failure-rate 0.2 --simulate-db-outage false
```
`--poison-every K` makes every K-th message bad, cycling through `--poison-kinds` (`json`, `negative`, `missing-customer`, or `all`).
`--simulate-db-outage true` throws `DatabaseTimeoutException` on valid messages so you can simulate a DB outage filling the DLQ.
Stop either app with Ctrl+C (producer flushes, consumer leaves the group cleanly).

---

## Experiment 1: start the cluster, read `--describe`
```powershell
docker compose up -d
docker compose ps          # kafka-1/2/3 should be "healthy"; kafka-init "Exited (0)"
.\scripts\describe-topics.ps1
```
(The script runs `kafka-topics.sh --describe` inside `kafka-1`.) Real output:
```
Topic: orders  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=2,retention.ms=604800000
  Topic: orders  Partition: 0  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
  Topic: orders  Partition: 1  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
  Topic: orders  Partition: 2  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
Topic: orders.dlq  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=2,retention.ms=2592000000
  ...
```
**What to observe**
- **Leader**: the broker id that serves all reads/writes for that partition. Leaders are spread over brokers (3, 1, 2) so load is balanced.
- **Replicas**: every broker holding a copy; the first listed is the *preferred* leader.
- **Isr** (in-sync replicas): replicas fully caught up with the leader. Only ISR members can become leader. With `acks=all` and `min.insync.replicas=2`, a write needs at least 2 ISR members.
- `orders.dlq` retention is 30 days vs 7 for `orders`.

## Experiment 2: keys map to partitions
```powershell
dotnet run --project src/KafkaLab.Producer -- --count 20 --keys 5 --rate-per-sec 10
```
Real output (trimmed, delivery reports arrive asynchronously so order interleaves):
```
22:07:56.924 [producer] ok  topic=orders partition=0 offset=0 key=order-001
22:07:56.925 [producer] ok  topic=orders partition=0 offset=1 key=order-004
22:07:56.925 [producer] ok  topic=orders partition=2 offset=0 key=order-005
22:07:56.925 [producer] ok  topic=orders partition=1 offset=0 key=order-002
22:07:56.925 [producer] ok  topic=orders partition=1 offset=1 key=order-003
...
22:07:57.939 [producer] done: enqueued=20 delivered=20 failed=0
```
Resulting mapping over all 20 messages: `order-001, order-004 → partition 0`, `order-002, order-003 → partition 1`, `order-005 → partition 2`.

**What to observe**: a key always hashes to the same partition, which gives *per-key ordering* (offsets of one key increase within one partition). 5 keys over 3 partitions is uneven: partition counts are decided by hash, not by balance. (The first run may print a harmless `Coordinator load in progress: retrying`: the idempotent producer waiting for the broker's coordinator.)

## Experiment 3: consumer groups and rebalancing
Use three terminals. Produce some messages first so there is data (`--count 60`).
```powershell
# Terminal A
dotnet run --project src/KafkaLab.Consumer -- --group payments
# Terminal B (after A is running)
dotnet run --project src/KafkaLab.Consumer -- --group payments
# Terminal C
dotnet run --project src/KafkaLab.Consumer -- --group payments
```
Expected assignment lines (exact split may vary):
```
[consumer:payments:A] REBALANCE assigned  -> orders[0], orders[1], orders[2]     # alone: owns all
[consumer:payments:A] REBALANCE revoked   <- orders[0], orders[1], orders[2]     # B joins
[consumer:payments:A] REBALANCE assigned  -> orders[0], orders[1]
[consumer:payments:B] REBALANCE assigned  -> orders[2]
...                                                                              # C joins: one partition each
```
Then a *different* group, which receives everything independently from the start:
```powershell
dotnet run --project src/KafkaLab.Consumer -- --group analytics
```
Stop a consumer with Ctrl+C and watch the rest rebalance immediately (it sends LeaveGroup).

**What to observe**: within a group each partition has exactly one owner, so more than 3 consumers would leave extras idle. Different groups keep separate offsets, so `analytics` re-reads all messages while `payments` is unaffected.

## Experiment 4: broker failure
```powershell
# terminal 1: produce for ~15s
dotnet run --project src/KafkaLab.Producer -- --count 60 --rate-per-sec 4 --keys 5
# terminal 2
.\scripts\leaders.ps1                    # who leads what
.\scripts\broker.ps1 stop 3              # stop a broker that leads a partition
.\scripts\leaders.ps1 -Via kafka-1       # leadership moved
.\scripts\describe-topics.ps1            # Isr no longer lists 3
.\scripts\broker.ps1 start 3
.\scripts\describe-topics.ps1            # after ~20s broker 3 is back in Isr
```
Real output of this run (producer ran `--count 60 --rate-per-sec 4`; broker 3 was stopped 5s in):
```
# after: docker stop kafka-3        (kafka-3 led partition 0)
Topic: orders  Partition: 0  Leader: 1  Replicas: 3,1,2  Isr: 1,2        <- leader 3 -> 1, ISR shrank
Topic: orders  Partition: 1  Leader: 1  Replicas: 1,2,3  Isr: 1,2
Topic: orders  Partition: 2  Leader: 2  Replicas: 2,3,1  Isr: 2,1

# producer output across the failure: one ~1s pause, no errors
22:10:47.910 [producer] ok  topic=orders partition=2 offset=9  key=order-005
22:10:48.943 [producer] ok  topic=orders partition=0 offset=19 key=order-004   <- resumed
22:10:51.620 [producer] client error: localhost:9096/3: Disconnected ... (fatal=False)
22:10:58.579 [producer] done: enqueued=60 delivered=60 failed=0

# ~25s after: docker start kafka-3
Topic: orders  Partition: 0  Leader: 1  Replicas: 3,1,2  Isr: 1,2,3        <- 3 is back in the ISR
Topic: orders  Partition: 1  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
Topic: orders  Partition: 2  Leader: 2  Replicas: 2,3,1  Isr: 2,1,3
```
(`--describe` run while kafka-3 is down prints a harmless `Couldn't resolve server kafka-3:19092` warning.)

**What to observe**: the controller elects a new leader from the ISR in seconds; producing continues because 2 of 3 replicas remain (`min.insync.replicas=2`). Stopping a *second* broker would make `acks=all` writes fail with `NotEnoughReplicas`: that is the trade-off for durability. A restarted broker catches up and rejoins the ISR; leadership does not automatically move back until preferred-leader election (it runs periodically).

## Experiment 5: poison messages and the DLQ
```powershell
dotnet run --project src/KafkaLab.Consumer                                   # terminal A
dotnet run --project src/KafkaLab.Producer -- --count 10 --poison-every 5     # terminal B
.\scripts\read-dlq.ps1
```
Real consumer output (excerpt):
```
[consumer:payments] p=1 o=1 key=order-003 attempt 1/3 failed (Transient: simulated downstream timeout); retrying in 200ms
[consumer:payments] p=1 o=1 key=order-003 attempt 2/3 failed (Transient: simulated downstream timeout); retrying in 400ms
[consumer:payments] p=1 o=1 key=order-003 processed order order-003 customer=cust-049 amount=77.29
[consumer:payments] p=2 o=4 key=order-005 permanent failure, no retry (JsonException: 't' is an invalid start of a property name...) -> DLQ
[consumer:payments] p=2 o=4 key=order-005 written to DLQ topic=orders.dlq partition=2 offset=0
[consumer:payments] p=2 o=4 key=order-005 committed (next offset 5)
[consumer:payments] p=0 o=8 key=order-001 attempt 1/3 failed ...        <- main stream keeps flowing
[consumer:payments] p=2 o=5 key=order-005 permanent failure, no retry (InvalidOrderException: amount must be positive but was -10.00.) -> DLQ
```
Real DLQ read (`read-dlq.ps1`; headers, then key, then value):
```
Partition:2 Offset:0 error-message:'t' is an invalid start of a property name. ... | error-type:JsonException | source-topic:orders | source-partition:2 | source-offset:4 | retry-count:0 | failed-at:2026-12-13T16:38:29.9578887+00:00 | consumer-group:payments   order-005   { this is not valid json
Partition:2 Offset:1 error-message:amount must be positive but was -10.00. | error-type:InvalidOrderException | source-topic:orders | source-partition:2 | source-offset:5 | retry-count:0 | ... | consumer-group:payments   order-005   {"orderId":"order-005","customerId":"cust-bad","amount":-10.00,...}
```
(The script ends with `TimeoutException ... Processed a total of N messages`: that is just the console consumer's `--timeout-ms` ending the read.)

**What to observe**: transient errors are retried with 200ms/400ms backoff and succeed; permanent errors skip retries (`retry-count:0`) and go straight to the DLQ with the original key and value plus diagnostic headers; the offset is committed *after* the DLQ write, so the consumer never gets stuck on a poison message. If the DLQ write fails, the offset is NOT committed and the consumer seeks back to retry.

## Experiment 6: consumer lag
```powershell
# 1. Consumer stopped, produce 30 messages
dotnet run --project src/KafkaLab.Producer -- --count 30 --rate-per-sec 0
.\scripts\consumer-lag.ps1
# 2. Start the consumer, then (in another terminal) check again
dotnet run --project src/KafkaLab.Consumer
.\scripts\consumer-lag.ps1
```
Real output after a fully caught-up consumer stopped:
```
Consumer group 'payments' has no active members.
GROUP     TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST  CLIENT-ID
payments  orders  0          12              12              0    -            -     -
payments  orders  1          12              12              0    -            -     -
payments  orders  2          6               6               0    -            -     -
```
After producing 30 more while stopped, LAG becomes the number of unread messages per partition; once the consumer runs, CONSUMER-ID/HOST/CLIENT-ID are filled in and LAG falls to 0.

**What to observe**: `LAG = LOG-END-OFFSET - CURRENT-OFFSET`. The committed offset lives in Kafka (`__consumer_offsets`), not in the consumer, which is why a restarted consumer resumes where it left off.

---

## AI DLQ Recovery Platform — Phase 2 (PostgreSQL & Kafka MCP Server)

### 1. Start infrastructure (Kafka + PostgreSQL)
```powershell
docker compose up -d
docker compose ps   # kafka-1/2/3 and kafkalab-postgres should be "healthy"
```

### 2. Apply EF Core database migrations (first time / after schema changes)
```powershell
dotnet ef database update --project src/KafkaLab.Infrastructure
```
Default connection string (override with `Database__ConnectionString`):
`Host=localhost;Port=5432;Database=kafkalab_recovery;Username=kafkalab;Password=kafkalab_dev`

### 3. Seed some DLQ failures (optional, if `orders.dlq` is empty)
```powershell
# Terminal 1: start consumer (or add --simulate-db-outage true to simulate a DB outage)
dotnet run --project src/KafkaLab.Consumer

# Terminal 2: send 10 orders with poison messages cycling across all 3 poison kinds
dotnet run --project src/KafkaLab.Producer -- --count 10 --keys 5 --poison-every 3 --poison-kinds all
```

### 4. Run the Kafka MCP Server
```powershell
dotnet run --project src/KafkaLab.McpServer
```
- MCP Streamable HTTP endpoint: `http://localhost:5100/mcp`
- Healthcheck: `http://localhost:5100/health/live` (returns `Healthy`)
- Exposed tools (read-only, dedicated `dlq-investigator` group):
  - `get_dlq_messages`
  - `ack_dlq_messages`
  - `get_original_message`
  - `get_topic_config`
  - `get_consumer_lag`
  - `get_message_headers`
  - `get_recent_failure_statistics`
  - `get_dlq_group_details`

### 5. Verify with live MCP integration tests
```powershell
dotnet test tests/KafkaLab.McpServer.Tests
```
This spins up `KafkaLab.McpServer` in-memory, connects a real `McpClient`, calls the investigation tools against the live 3-broker Kafka cluster & PostgreSQL, and asserts that the production `payments` consumer group offsets remain untouched.

---

## AI DLQ Recovery Platform — Phase 3 (Deterministic Grouping Engine & Agent)

### 1. Make sure the latest migration is applied
```powershell
dotnet ef database update --project src/KafkaLab.Infrastructure
```

### 2. Run the Agent worker (with `KafkaLab.McpServer` running)
```powershell
# Continuous polling (every 5s):
dotnet run --project src/KafkaLab.Agent

# Or single-pass ingestion & grouping, then exit:
dotnet run --project src/KafkaLab.Agent -- --Agent:RunOnce true
```
The agent reads batches from `orders.dlq` via `get_dlq_messages`, computes deterministic fingerprints (`FailureFingerprinter`), persists `dlq_messages` + `incidents` + `incident_messages` in PostgreSQL, and only then calls `ack_dlq_messages`.

### 3. Inspect grouped incidents in PostgreSQL
```powershell
docker exec kafkalab-postgres psql -U kafkalab -d kafkalab_recovery -c "SELECT id, error_type, payload_shape, message_count, status FROM incidents ORDER BY last_seen DESC;"
```

### 4. Run the fingerprinting & 520-message scale tests
```powershell
dotnet test tests/KafkaLab.Agent.Tests
```
Note: if `KafkaLab.McpServer` or `KafkaLab.Consumer` is currently running in another terminal in `Debug` mode, run tests with `-c Release` so MSBuild does not collide with locked `.dll` files:
```powershell
dotnet test -c Release
```

---

## Design notes and known limitations
- **Idempotency key** is `orderId + createdAt`, not just `orderId`: the producer reuses orderIds (`--keys`), so `orderId` alone would wrongly flag different events as duplicates.
- The idempotency set is **in memory** (lost on restart; not shared between consumers). Real systems use a durable store.
- Retries **block the partition** while backing off (simple and ordered; production systems often use retry topics).
- Unknown exceptions are classified *transient*; see `ErrorClassifier` and its tests.
- Delivery is **at-least-once**; the DLQ `retry-count` is the number of retries actually performed.
- Windows scripts only (PowerShell). Kafka CLI tools run inside the containers.
- Reset everything: `docker compose down -v`.
