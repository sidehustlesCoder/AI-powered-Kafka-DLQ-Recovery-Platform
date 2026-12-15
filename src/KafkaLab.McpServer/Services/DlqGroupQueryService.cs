using System.Text;
using KafkaLab.Infrastructure.Persistence;
using KafkaLab.McpServer.Models;
using Microsoft.EntityFrameworkCore;

namespace KafkaLab.McpServer.Services;

public interface IDlqGroupQueryService
{
    Task<RecentFailureStatisticsResult> GetRecentFailureStatisticsAsync(int windowMinutes, CancellationToken ct);
    Task<DlqGroupDetailsResult> GetDlqGroupDetailsAsync(string incidentId, int sampleLimit, CancellationToken ct);
}

public sealed class DlqGroupQueryService(RecoveryDbContext db) : IDlqGroupQueryService
{
    public async Task<RecentFailureStatisticsResult> GetRecentFailureStatisticsAsync(int windowMinutes, CancellationToken ct)
    {
        if (windowMinutes is < 1 or > 43_200)
            throw new ArgumentOutOfRangeException(nameof(windowMinutes), "windowMinutes must be between 1 and 43200.");

        var cutoff = DateTimeOffset.UtcNow.AddMinutes(-windowMinutes);

        var recent = await db.DlqMessages
            .AsNoTracking()
            .Where(m => m.FailedAt >= cutoff)
            .Select(m => new { m.ErrorType, m.SourcePartition, m.FailedAt })
            .ToListAsync(ct);

        var byErrorType = recent
            .GroupBy(m => m.ErrorType ?? "<unknown>")
            .Select(g => new ErrorTypeStat(g.Key, g.Count(), g.Max(x => x.FailedAt)))
            .OrderByDescending(s => s.Count)
            .ToList();

        var byPartition = recent
            .GroupBy(m => m.SourcePartition)
            .Select(g => new PartitionFailureStat(g.Key, g.Count()))
            .OrderBy(s => s.Partition)
            .ToList();

        var openIncidents = await db.Incidents
            .AsNoTracking()
            .CountAsync(i => i.Status != Domain.Incidents.IncidentStatus.Completed
                          && i.Status != Domain.Incidents.IncidentStatus.Rejected, ct);

        return new RecentFailureStatisticsResult(
            windowMinutes,
            recent.Count,
            openIncidents,
            byErrorType,
            byPartition);
    }

    public async Task<DlqGroupDetailsResult> GetDlqGroupDetailsAsync(string incidentId, int sampleLimit, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(incidentId))
            throw new ArgumentException("incidentId is required.", nameof(incidentId));
        if (sampleLimit is < 1 or > 50)
            throw new ArgumentOutOfRangeException(nameof(sampleLimit), "sampleLimit must be between 1 and 50.");

        var incident = await db.Incidents
            .AsNoTracking()
            .FirstOrDefaultAsync(i => i.Id == incidentId, ct);

        if (incident is null)
        {
            return new DlqGroupDetailsResult(false, incidentId, null, null, null, null, null, 0, null, null, [], []);
        }

        var joined = await (
            from im in db.IncidentMessages.AsNoTracking()
            join m in db.DlqMessages.AsNoTracking() on im.FailureId equals m.FailureId
            where im.IncidentId == incidentId
            orderby m.FailedAt descending
            select m)
            .ToListAsync(ct);

        var partDist = joined
            .GroupBy(m => m.SourcePartition)
            .Select(g => new PartitionFailureStat(g.Key, g.Count()))
            .OrderBy(p => p.Partition)
            .ToList();

        var samples = joined
            .Take(sampleLimit)
            .Select(m => new DlqSampleMessage(
                m.FailureId,
                m.KafkaKey,
                TruncateUtf8(m.Payload, 512),
                m.SourcePartition,
                m.SourceOffset,
                m.RetryCount,
                m.FailedAt,
                m.ErrorMessageRaw))
            .ToList();

        return new DlqGroupDetailsResult(
            true,
            incident.Id,
            incident.Fingerprint,
            incident.Status.ToString(),
            incident.ErrorType,
            incident.NormalizedMessage,
            incident.PayloadShape,
            incident.MessageCount,
            incident.FirstSeen,
            incident.LastSeen,
            partDist,
            samples);
    }

    private static string TruncateUtf8(byte[] bytes, int maxChars)
    {
        if (bytes.Length == 0) return string.Empty;
        var text = Encoding.UTF8.GetString(bytes);
        return text.Length <= maxChars ? text : text[..maxChars] + "...";
    }
}
