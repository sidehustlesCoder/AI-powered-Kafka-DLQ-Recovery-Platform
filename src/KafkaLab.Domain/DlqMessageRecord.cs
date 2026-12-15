namespace KafkaLab.Domain;

public enum DlqMessageStatus
{
    New = 0,
    Grouped = 1,
    Replayed = 2,
    Discarded = 3,
    Recovered = 4,
}

/// <summary>
/// Durable copy of a DLQ record stored in PostgreSQL. Once persisted, recovery no longer
/// depends on Kafka topic retention.
/// </summary>
public sealed class DlqMessageRecord
{
    public required string FailureId { get; init; }
    public required string DlqTopic { get; init; }
    public int DlqPartition { get; init; }
    public long DlqOffset { get; init; }
    public string? KafkaKey { get; init; }
    public required byte[] Payload { get; init; }
    public required string HeadersJson { get; init; }
    public string? ErrorType { get; init; }
    public string? ErrorTypeFull { get; init; }
    public string? ErrorMessageRaw { get; init; }
    public string? ErrorMessageNormalized { get; set; }
    public required string SourceTopic { get; init; }
    public int SourcePartition { get; init; }
    public long SourceOffset { get; init; }
    public DateTimeOffset? SourceTimestamp { get; init; }
    public int RetryCount { get; init; }
    public DateTimeOffset FailedAt { get; init; }
    public string? ConsumerGroup { get; init; }
    public string? Fingerprint { get; set; }
    public required string LineageRootId { get; init; }
    public int ReplayGeneration { get; init; }
    public DlqMessageStatus Status { get; set; } = DlqMessageStatus.New;
    public DateTimeOffset IngestedAt { get; init; } = DateTimeOffset.UtcNow;
}

/// <summary>Append-only audit trail for every human, agent, and recovery action.</summary>
public sealed class AuditEventRecord
{
    public long Id { get; init; }
    public required string Actor { get; init; }
    public required string Action { get; init; }
    public required string EntityType { get; init; }
    public required string EntityId { get; init; }
    public required string DataJson { get; init; }
    public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
}
