using System.ComponentModel;
using KafkaLab.McpServer.Models;
using KafkaLab.McpServer.Services;
using ModelContextProtocol.Server;

namespace KafkaLab.McpServer.Tools;

/// <summary>
/// Read-only Kafka investigation tools exposed over MCP.
/// Every tool enforces bounded inputs, topic allow-lists, and a dedicated investigation consumer group
/// so production consumer offsets are never affected.
/// </summary>
[McpServerToolType]
public sealed class KafkaInvestigationTools(
    IKafkaInvestigationService investigation,
    IDlqGroupQueryService groupQuery)
{
    [McpServerTool(Name = "get_dlq_messages")]
    [Description("Reads a bounded batch of dead-letter messages from orders.dlq using the dedicated 'dlq-investigator' group without modifying production consumer offsets. Returns structured failure metadata and a cursorToken for ack_dlq_messages.")]
    public Task<GetDlqMessagesResult> GetDlqMessages(
        [Description("Maximum number of messages to return (1..500, default 50).")] int maxMessages = 50,
        [Description("Optional partition filter (0..2).")] int? partition = null,
        [Description("Optional starting offset (requires partition). Defaults to the investigation group's committed offset.")] long? fromOffset = null,
        CancellationToken ct = default) =>
        investigation.GetDlqMessagesAsync(maxMessages, partition, fromOffset, ct);

    [McpServerTool(Name = "ack_dlq_messages")]
    [Description("Commits the investigation group's offsets after the caller has durably persisted the batch returned by get_dlq_messages.")]
    public Task<AckDlqMessagesResult> AckDlqMessages(
        [Description("The cursorToken returned by get_dlq_messages.")] string cursorToken,
        CancellationToken ct = default) =>
        investigation.AckDlqMessagesAsync(cursorToken, ct);

    [McpServerTool(Name = "get_original_message")]
    [Description("Looks up a specific record by topic, partition, and offset. Returns available=false with a clear reason if the message expired due to retention.")]
    public Task<OriginalMessageResult> GetOriginalMessage(
        [Description("Allowed topic name ('orders' or 'orders.dlq').")] string topic,
        [Description("Partition number.")] int partition,
        [Description("Message offset.")] long offset,
        CancellationToken ct = default) =>
        investigation.GetOriginalMessageAsync(topic, partition, offset, ct);

    [McpServerTool(Name = "get_topic_config")]
    [Description("Returns partition leadership, replicas, ISR, and broker topic configuration for an allowed topic.")]
    public Task<TopicConfigResult> GetTopicConfig(
        [Description("Allowed topic name ('orders' or 'orders.dlq').")] string topic,
        CancellationToken ct = default) =>
        investigation.GetTopicConfigAsync(topic, ct);

    [McpServerTool(Name = "get_consumer_lag")]
    [Description("Returns per-partition current offset, log-end offset, and lag for a consumer group.")]
    public Task<ConsumerLagResult> GetConsumerLag(
        [Description("Consumer group id (e.g. 'payments').")] string groupId = "payments",
        [Description("Optional allowed topic name (default 'orders').")] string? topic = null,
        CancellationToken ct = default) =>
        investigation.GetConsumerLagAsync(groupId, topic, ct);

    [McpServerTool(Name = "get_message_headers")]
    [Description("Reads only the headers of a specific Kafka record on an allow-listed topic.")]
    public Task<MessageHeadersResult> GetMessageHeaders(
        [Description("Allowed topic name ('orders' or 'orders.dlq').")] string topic,
        [Description("Partition number.")] int partition,
        [Description("Message offset.")] long offset,
        CancellationToken ct = default) =>
        investigation.GetMessageHeadersAsync(topic, partition, offset, ct);

    [McpServerTool(Name = "get_recent_failure_statistics")]
    [Description("Returns aggregated DLQ failure counts by error type and source partition over a recent time window.")]
    public Task<RecentFailureStatisticsResult> GetRecentFailureStatistics(
        [Description("Lookback window in minutes (1..43200, default 60).")] int windowMinutes = 60,
        CancellationToken ct = default) =>
        groupQuery.GetRecentFailureStatisticsAsync(windowMinutes, ct);

    [McpServerTool(Name = "get_dlq_group_details")]
    [Description("Returns incident metadata, partition distribution, and representative sample payloads for an incident group.")]
    public Task<DlqGroupDetailsResult> GetDlqGroupDetails(
        [Description("Incident ID (e.g. 'INC-20261215-A1B2C3D4').")] string incidentId,
        [Description("Maximum representative samples to include (1..50, default 5).")] int sampleLimit = 5,
        CancellationToken ct = default) =>
        groupQuery.GetDlqGroupDetailsAsync(incidentId, sampleLimit, ct);
}
