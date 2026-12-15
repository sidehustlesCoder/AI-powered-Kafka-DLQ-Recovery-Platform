using System.Text;
using Confluent.Kafka;
using KafkaLab.Domain;
using KafkaLab.McpServer.Models;
using KafkaLab.Shared;

namespace KafkaLab.McpServer.Services;

/// <summary>
/// Converts raw Kafka <see cref="ConsumeResult{TKey,TValue}"/> records from <c>orders.dlq</c>
/// into structured <see cref="DlqMessageDto"/> records without mutating or interpreting business payloads.
/// </summary>
public static class DlqRecordMapper
{
    public static DlqMessageDto Map(ConsumeResult<byte[], byte[]> cr)
    {
        var headers = DecodeHeaders(cr.Message.Headers);

        var sourceTopic = GetString(headers, DlqHeaders.SourceTopic) ?? cr.Topic;
        var sourcePartition = GetInt(headers, DlqHeaders.SourcePartition) ?? cr.Partition.Value;
        var sourceOffset = GetLong(headers, DlqHeaders.SourceOffset) ?? cr.Offset.Value;

        var hasSourceCoords = headers.ContainsKey(DlqHeaders.SourceTopic)
                              && headers.ContainsKey(DlqHeaders.SourcePartition)
                              && headers.ContainsKey(DlqHeaders.SourceOffset);

        var failureId = GetString(headers, DlqHeaders.FailureId)
                        ?? (hasSourceCoords
                            ? FailureIdentity.Compute(sourceTopic, sourcePartition, sourceOffset)
                            : FailureIdentity.ComputeFromDlqFallback(cr.Topic, cr.Partition.Value, cr.Offset.Value));

        var lineageRootId = GetString(headers, DlqHeaders.LineageRootId) ?? failureId;
        var replayGen = GetInt(headers, DlqHeaders.ReplayGeneration) ?? 0;
        var retryCount = GetInt(headers, DlqHeaders.RetryCount) ?? 0;

        var failedAt = DateTimeOffset.TryParse(GetString(headers, DlqHeaders.FailedAt), out var parsedFailed)
            ? parsedFailed
            : new DateTimeOffset(cr.Message.Timestamp.UtcDateTime, TimeSpan.Zero);

        DateTimeOffset? sourceTimestamp = DateTimeOffset.TryParse(GetString(headers, DlqHeaders.SourceTimestamp), out var parsedSrcTs)
            ? parsedSrcTs
            : null;

        var key = cr.Message.Key is { Length: > 0 } k ? Encoding.UTF8.GetString(k) : null;
        var (payload, isUtf8) = DecodePayload(cr.Message.Value);

        return new DlqMessageDto(
            FailureId: failureId,
            DlqTopic: cr.Topic,
            DlqPartition: cr.Partition.Value,
            DlqOffset: cr.Offset.Value,
            KafkaKey: key,
            Payload: payload,
            PayloadIsUtf8: isUtf8,
            ErrorType: GetString(headers, DlqHeaders.ErrorType),
            ErrorTypeFull: GetString(headers, DlqHeaders.ErrorTypeFull),
            ErrorMessage: GetString(headers, DlqHeaders.ErrorMessage),
            SourceTopic: sourceTopic,
            SourcePartition: sourcePartition,
            SourceOffset: sourceOffset,
            SourceTimestamp: sourceTimestamp,
            RetryCount: retryCount,
            FailedAt: failedAt,
            ConsumerGroup: GetString(headers, DlqHeaders.ConsumerGroup),
            LineageRootId: lineageRootId,
            ReplayGeneration: replayGen,
            Headers: headers);
    }

    public static IReadOnlyDictionary<string, string> DecodeHeaders(Headers? raw)
    {
        var dict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (raw is null) return dict;

        foreach (var h in raw)
        {
            var bytes = h.GetValueBytes();
            dict[h.Key] = bytes is null ? string.Empty : Encoding.UTF8.GetString(bytes);
        }
        return dict;
    }

    private static (string Text, bool IsUtf8) DecodePayload(byte[]? raw)
    {
        if (raw is null || raw.Length == 0) return (string.Empty, true);
        try
        {
            var utf8Strict = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
            return (utf8Strict.GetString(raw), true);
        }
        catch (DecoderFallbackException)
        {
            return (Convert.ToBase64String(raw), false);
        }
    }

    private static string? GetString(IReadOnlyDictionary<string, string> headers, string key) =>
        headers.TryGetValue(key, out var val) && !string.IsNullOrEmpty(val) ? val : null;

    private static int? GetInt(IReadOnlyDictionary<string, string> headers, string key) =>
        headers.TryGetValue(key, out var val) && int.TryParse(val, out var n) ? n : null;

    private static long? GetLong(IReadOnlyDictionary<string, string> headers, string key) =>
        headers.TryGetValue(key, out var val) && long.TryParse(val, out var n) ? n : null;
}
