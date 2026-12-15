namespace KafkaLab.Domain.Incidents;

public enum IncidentStatus
{
    Open = 0,
    Investigating = 1,
    Analyzed = 2,
    AwaitingApproval = 3,
    Approved = 4,
    Rejected = 5,
    Escalated = 6,
    Executing = 7,
    Verifying = 8,
    Completed = 9,
    PartiallyCompleted = 10,
    Failed = 11,
    VerificationPending = 12,
}

/// <summary>
/// Represents a single logical failure group in PostgreSQL.
/// Multiple <see cref="DlqMessageRecord"/>s with the same deterministic <see cref="Fingerprint"/>
/// map to one open incident without losing individual message references.
/// </summary>
public sealed class IncidentRecord
{
    public required string Id { get; init; }
    public required string Fingerprint { get; init; }
    public required string SourceTopic { get; init; }
    public string? ConsumerGroup { get; init; }
    public string? ErrorType { get; init; }
    public required string NormalizedMessage { get; init; }
    public required string PayloadShape { get; init; }
    public IncidentStatus Status { get; set; } = IncidentStatus.Open;
    public int Version { get; set; } = 1;
    public int MessageCount { get; set; }
    public DateTimeOffset FirstSeen { get; set; }
    public DateTimeOffset LastSeen { get; set; }
    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;
    public DateTimeOffset UpdatedAt { get; set; } = DateTimeOffset.UtcNow;

    public static string NewId(string fingerprint, DateTimeOffset timestamp) =>
        $"INC-{timestamp:yyyyMMdd}-{fingerprint[..8].ToUpperInvariant()}";

    public void AttachMessage(DateTimeOffset failedAt)
    {
        MessageCount++;
        Version++;
        if (failedAt < FirstSeen) FirstSeen = failedAt;
        if (failedAt > LastSeen) LastSeen = failedAt;
        UpdatedAt = DateTimeOffset.UtcNow;
    }
}

public sealed class IncidentMessageRecord
{
    public required string IncidentId { get; init; }
    public required string FailureId { get; init; }
    public DateTimeOffset AddedAt { get; init; } = DateTimeOffset.UtcNow;
}
