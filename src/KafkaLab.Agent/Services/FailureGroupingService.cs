using System.Text;
using System.Text.Json;
using KafkaLab.Domain;
using KafkaLab.Domain.Grouping;
using KafkaLab.Domain.Incidents;
using KafkaLab.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;

namespace KafkaLab.Agent.Services;

public sealed record IncomingDlqMessage(
    string FailureId,
    string DlqTopic,
    int DlqPartition,
    long DlqOffset,
    string? KafkaKey,
    byte[] Payload,
    IReadOnlyDictionary<string, string> Headers,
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
    int ReplayGeneration);

public sealed record GroupingBatchSummary(
    int Received,
    int NewlyIngested,
    int DuplicatesSkipped,
    int IncidentsCreated,
    int IncidentsUpdated);

public interface IFailureGroupingService
{
    Task<GroupingBatchSummary> IngestAndGroupAsync(IReadOnlyList<IncomingDlqMessage> batch, CancellationToken ct);
}

/// <summary>
/// Persists DLQ messages idempotently and groups them into deterministic <see cref="IncidentRecord"/>s
/// in PostgreSQL without losing any individual message reference.
/// </summary>
public sealed class FailureGroupingService(
    RecoveryDbContext db,
    ILogger<FailureGroupingService> logger) : IFailureGroupingService
{
    private const int MaxConcurrencyRetries = 3;

    public async Task<GroupingBatchSummary> IngestAndGroupAsync(IReadOnlyList<IncomingDlqMessage> batch, CancellationToken ct)
    {
        if (batch.Count == 0)
            return new GroupingBatchSummary(0, 0, 0, 0, 0);

        // Deduplicate within the incoming batch itself first.
        var distinctBatch = batch
            .GroupBy(m => m.FailureId, StringComparer.Ordinal)
            .Select(g => g.First())
            .ToList();

        var incomingIds = distinctBatch.Select(m => m.FailureId).ToList();
        var existingIds = (await db.DlqMessages
                .AsNoTracking()
                .Where(m => incomingIds.Contains(m.FailureId))
                .Select(m => m.FailureId)
                .ToListAsync(ct))
            .ToHashSet(StringComparer.Ordinal);

        var newMessages = distinctBatch.Where(m => !existingIds.Contains(m.FailureId)).ToList();
        var skipped = batch.Count - newMessages.Count;

        if (newMessages.Count == 0)
        {
            logger.LogDebug("All {Count} DLQ messages in batch were already ingested.", batch.Count);
            return new GroupingBatchSummary(batch.Count, 0, skipped, 0, 0);
        }

        // Compute deterministic fingerprints and prepare DlqMessageRecords.
        var prepared = newMessages.Select(m =>
        {
            var fp = FailureFingerprinter.Compute(
                m.SourceTopic,
                m.ConsumerGroup,
                m.ErrorTypeFull ?? m.ErrorType,
                m.ErrorMessage,
                m.Payload);

            var record = new DlqMessageRecord
            {
                FailureId = m.FailureId,
                DlqTopic = m.DlqTopic,
                DlqPartition = m.DlqPartition,
                DlqOffset = m.DlqOffset,
                KafkaKey = m.KafkaKey,
                Payload = m.Payload,
                HeadersJson = JsonSerializer.Serialize(m.Headers),
                ErrorType = m.ErrorType,
                ErrorTypeFull = m.ErrorTypeFull,
                ErrorMessageRaw = m.ErrorMessage,
                ErrorMessageNormalized = fp.NormalizedMessage,
                SourceTopic = m.SourceTopic,
                SourcePartition = m.SourcePartition,
                SourceOffset = m.SourceOffset,
                SourceTimestamp = m.SourceTimestamp,
                RetryCount = m.RetryCount,
                FailedAt = m.FailedAt,
                ConsumerGroup = m.ConsumerGroup,
                Fingerprint = fp.Fingerprint,
                LineageRootId = m.LineageRootId,
                ReplayGeneration = m.ReplayGeneration,
                Status = DlqMessageStatus.Grouped,
            };

            return (Message: m, Record: record, Fingerprint: fp);
        }).ToList();

        for (var attempt = 1; attempt <= MaxConcurrencyRetries; attempt++)
        {
            try
            {
                return await PersistBatchAsync(batch.Count, skipped, prepared, ct);
            }
            catch (DbUpdateConcurrencyException) when (attempt < MaxConcurrencyRetries)
            {
                db.ChangeTracker.Clear();
                logger.LogWarning("Optimistic concurrency conflict while grouping (attempt {Attempt}/{Max}); retrying...",
                    attempt, MaxConcurrencyRetries);
            }
        }

        // Final attempt lets exception surface if conflict persists.
        return await PersistBatchAsync(batch.Count, skipped, prepared, ct);
    }

    private async Task<GroupingBatchSummary> PersistBatchAsync(
        int receivedCount,
        int skippedCount,
        List<(IncomingDlqMessage Message, DlqMessageRecord Record, FingerprintResult Fingerprint)> prepared,
        CancellationToken ct)
    {
        var fingerprints = prepared.Select(p => p.Fingerprint.Fingerprint).Distinct().ToList();

        var openIncidents = await db.Incidents
            .Where(i => fingerprints.Contains(i.Fingerprint)
                        && i.Status != IncidentStatus.Completed
                        && i.Status != IncidentStatus.Rejected
                        && i.Status != IncidentStatus.Failed)
            .ToDictionaryAsync(i => i.Fingerprint, StringComparer.Ordinal, ct);

        var created = 0;
        var updated = 0;

        foreach (var group in prepared.GroupBy(p => p.Fingerprint.Fingerprint, StringComparer.Ordinal))
        {
            var first = group.First();
            if (!openIncidents.TryGetValue(group.Key, out var incident))
            {
                var firstFailedAt = group.Min(x => x.Message.FailedAt);
                incident = new IncidentRecord
                {
                    Id = IncidentRecord.NewId(group.Key, firstFailedAt),
                    Fingerprint = group.Key,
                    SourceTopic = first.Message.SourceTopic,
                    ConsumerGroup = first.Message.ConsumerGroup,
                    ErrorType = first.Message.ErrorType,
                    NormalizedMessage = first.Fingerprint.NormalizedMessage,
                    PayloadShape = first.Fingerprint.PayloadShape,
                    Status = IncidentStatus.Open,
                    Version = 0,
                    MessageCount = 0,
                    FirstSeen = firstFailedAt,
                    LastSeen = firstFailedAt,
                };
                db.Incidents.Add(incident);
                openIncidents[group.Key] = incident;
                created++;
            }
            else
            {
                updated++;
            }

            foreach (var item in group)
            {
                db.DlqMessages.Add(item.Record);
                db.IncidentMessages.Add(new IncidentMessageRecord
                {
                    IncidentId = incident.Id,
                    FailureId = item.Record.FailureId,
                });
                incident.AttachMessage(item.Message.FailedAt);
            }
        }

        await db.SaveChangesAsync(ct);

        logger.LogInformation(
            "Grouped {NewlyIngested} new DLQ messages (skipped {Skipped} duplicates): {Created} incidents created, {Updated} updated.",
            prepared.Count, skippedCount, created, updated);

        return new GroupingBatchSummary(receivedCount, prepared.Count, skippedCount, created, updated);
    }
}
