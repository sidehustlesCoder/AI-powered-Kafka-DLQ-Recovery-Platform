namespace KafkaLab.Shared;

/// <summary>Single source of truth for topic names, so a typo can't create a silent mismatch.</summary>
public static class Topics
{
    public const string Orders = "orders";
    public const string OrdersDlq = "orders.dlq";

    public static readonly IReadOnlySet<string> Allowed = new HashSet<string>(StringComparer.Ordinal)
    {
        Orders,
        OrdersDlq,
    };

    public static bool IsAllowed(string? topic) =>
        !string.IsNullOrWhiteSpace(topic) && Allowed.Contains(topic);
}

/// <summary>
/// Header names written on every dead-lettered record. They carry the "why and where from"
/// so an operator can diagnose or replay the message without guessing.
/// </summary>
public static class DlqHeaders
{
    public const string ErrorMessage = "error-message";
    public const string ErrorType = "error-type";
    public const string SourceTopic = "source-topic";
    public const string SourcePartition = "source-partition";
    public const string SourceOffset = "source-offset";
    public const string RetryCount = "retry-count";
    public const string FailedAt = "failed-at";
    public const string ConsumerGroup = "consumer-group";

    // Enrichment headers added in Phase 2 for deterministic identity, lineage, and grouping.
    public const string FailureId = "failure-id";
    public const string ErrorTypeFull = "error-type-full";
    public const string SourceTimestamp = "source-timestamp";
    public const string AppVersion = "app-version";
    public const string ConsumerHost = "consumer-host";
    public const string LineageRootId = "lineage-root-id";
    public const string ReplayGeneration = "replay-generation";
}

/// <summary>
/// Provenance headers attached when a message is replayed from the DLQ back to its source topic.
/// </summary>
public static class ReplayHeaders
{
    public const string ReplayedFromTopic = "replayed-from-topic";
    public const string ReplayedFromPartition = "replayed-from-partition";
    public const string ReplayedFromOffset = "replayed-from-offset";
    public const string ReplayIncidentId = "replay-incident-id";
    public const string ReplayExecutionId = "replay-execution-id";
    public const string ReplayedAt = "replayed-at";
    public const string ReplayAttempt = "replay-attempt";
    public const string TraceParent = "traceparent";
}
