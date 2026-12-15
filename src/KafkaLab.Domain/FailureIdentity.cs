using System.Security.Cryptography;
using System.Text;

namespace KafkaLab.Domain;

/// <summary>
/// Derives a deterministic, collision-resistant identity for a failed Kafka message.
/// Using the source topic/partition/offset means even if a consumer crashes after writing to
/// the DLQ and before committing its offset (producing a duplicate DLQ record), both copies
/// compute the same <c>FailureId</c> and collapse to a single row in PostgreSQL.
/// </summary>
public static class FailureIdentity
{
    public static string Compute(string sourceTopic, int sourcePartition, long sourceOffset)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceTopic);
        var input = $"{sourceTopic}|{sourcePartition}|{sourceOffset}";
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(input));
        return Convert.ToHexString(hash).ToLowerInvariant();
    }

    public static string ComputeFromDlqFallback(string dlqTopic, int dlqPartition, long dlqOffset) =>
        Compute($"dlq:{dlqTopic}", dlqPartition, dlqOffset);
}
