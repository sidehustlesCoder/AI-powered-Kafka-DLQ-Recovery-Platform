# 05 — MCP Tools Reference

`KafkaLab.McpServer` exposes controlled Kafka investigation (and later recovery) tools over
**Streamable HTTP** at `http://localhost:5100/mcp` (health check at `/health/live`).

## Phase 2 Read Tools

| Tool | Inputs | Behaviour & Safety |
|---|---|---|
| `get_dlq_messages` | `maxMessages` (1..500, default 50), `partition?`, `fromOffset?` | Uses `Assign` with dedicated group `dlq-investigator`. Never triggers rebalances and never touches `payments` offsets. Returns `DlqMessageDto[]` + `cursorToken`. |
| `ack_dlq_messages` | `cursorToken` | Commits `dlq-investigator` offsets only after the caller has persisted the batch. |
| `get_original_message` | `topic`, `partition`, `offset` | Enforces topic allow-list (`orders`, `orders.dlq`). Checks watermarks first and returns `available=false` with reason if expired by retention or beyond high watermark. |
| `get_topic_config` | `topic` | Allow-listed. Returns partition leaders, replicas, ISR, and topic configs (`min.insync.replicas`, `retention.ms`, etc.). |
| `get_consumer_lag` | `groupId` (default `payments`), `topic?` (default `orders`) | Allow-listed. Returns consumer group state, per-partition committed offset, log-end offset, and lag. |

## Sequence: Safe DLQ Ingestion

```mermaid
sequenceDiagram
  participant A as Agent / Client
  participant M as KafkaLab.McpServer
  participant DLQ as orders.dlq
  participant DB as PostgreSQL

  A->>M: get_dlq_messages(maxMessages=50)
  M->>DLQ: Assign(dlq-investigator), Consume up to 50 or EOF
  DLQ-->>M: records
  M-->>A: DlqMessageDto[] + cursorToken (uncommitted)
  A->>DB: Persist dlq_messages (UNIQUE failure_id)
  A->>M: ack_dlq_messages(cursorToken)
  M->>DLQ: Commit(dlq-investigator)
```
