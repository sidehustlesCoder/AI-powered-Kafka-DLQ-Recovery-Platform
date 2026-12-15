namespace KafkaLab.McpServer.Models;

public sealed record DlqMessageDto(
    string FailureId,
    string DlqTopic,
    int DlqPartition,
    long DlqOffset,
    string? KafkaKey,
    string Payload,
    bool PayloadIsUtf8,
    string? ErrorType,
    string? ErrorTypeFull,
    string? ErrorMessage,
    string SourceTopic,
    int SourcePartition,
    long SourceOffset,
    DateTimeOffset? SourceTimestamp,
    int RetryCount,
    DateTimeOffset FailedAt,
    string? ConsumerGroup,
    string LineageRootId,
    int ReplayGeneration,
    IReadOnlyDictionary<string, string> Headers);

public sealed record PartitionOffsetCursor(int Partition, long NextOffset);

public sealed record GetDlqMessagesResult(
    IReadOnlyList<DlqMessageDto> Messages,
    int Count,
    bool HasMore,
    IReadOnlyList<PartitionOffsetCursor> NextOffsets,
    string? CursorToken);

public sealed record AckDlqMessagesResult(
    string GroupId,
    IReadOnlyList<PartitionOffsetCursor> CommittedOffsets);

public sealed record OriginalMessageResult(
    bool Available,
    string? UnavailableReason,
    string Topic,
    int Partition,
    long Offset,
    long LogStartOffset,
    long HighWatermark,
    string? Key,
    string? Value,
    DateTimeOffset? Timestamp,
    IReadOnlyDictionary<string, string> Headers);

public sealed record PartitionReplicaInfo(
    int Partition,
    int Leader,
    int[] Replicas,
    int[] Isr);

public sealed record TopicConfigResult(
    string Topic,
    int PartitionCount,
    IReadOnlyList<PartitionReplicaInfo> Partitions,
    IReadOnlyDictionary<string, string> Configs);

public sealed record PartitionLagInfo(
    string Topic,
    int Partition,
    long CurrentOffset,
    long LogEndOffset,
    long Lag);

public sealed record ConsumerLagResult(
    string GroupId,
    string State,
    long TotalLag,
    IReadOnlyList<PartitionLagInfo> Partitions);

public sealed record MessageHeadersResult(
    bool Available,
    string? UnavailableReason,
    string Topic,
    int Partition,
    long Offset,
    IReadOnlyDictionary<string, string> Headers);

public sealed record ErrorTypeStat(
    string ErrorType,
    int Count,
    DateTimeOffset LatestFailure);

public sealed record PartitionFailureStat(
    int Partition,
    int Count);

public sealed record RecentFailureStatisticsResult(
    int WindowMinutes,
    int TotalMessages,
    int OpenIncidents,
    IReadOnlyList<ErrorTypeStat> ByErrorType,
    IReadOnlyList<PartitionFailureStat> BySourcePartition);

public sealed record DlqSampleMessage(
    string FailureId,
    string? KafkaKey,
    string PayloadPreview,
    int SourcePartition,
    long SourceOffset,
    int RetryCount,
    DateTimeOffset FailedAt,
    string? ErrorMessage);

public sealed record DlqGroupDetailsResult(
    bool Found,
    string IncidentId,
    string? Fingerprint,
    string? Status,
    string? ErrorType,
    string? NormalizedMessage,
    string? PayloadShape,
    int MessageCount,
    DateTimeOffset? FirstSeen,
    DateTimeOffset? LastSeen,
    IReadOnlyList<PartitionFailureStat> PartitionDistribution,
    IReadOnlyList<DlqSampleMessage> RepresentativeSamples);
