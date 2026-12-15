using System.Text;
using KafkaLab.Agent.Services;
using KafkaLab.Domain;
using KafkaLab.Infrastructure.Persistence;
using KafkaLab.Shared;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaLab.Agent.Tests;

[Trait("Category", "Integration")]
public sealed class FailureGroupingScaleTests
{
    private static RecoveryDbContext CreateDbContext()
    {
        var conn = Environment.GetEnvironmentVariable("Database__ConnectionString")
                   ?? "Host=localhost;Port=5432;Database=kafkalab_recovery;Username=kafkalab;Password=kafkalab_dev";

        var opts = new DbContextOptionsBuilder<RecoveryDbContext>()
            .UseNpgsql(conn)
            .Options;

        return new RecoveryDbContext(opts);
    }

    [Fact]
    public async Task Groups_520_simulated_dlq_messages_into_4_incidents_without_losing_references()
    {
        var testGroup = $"scale-test-{Guid.NewGuid():N}";
        await using var db = CreateDbContext();
        var sut = new FailureGroupingService(db, NullLogger<FailureGroupingService>.Instance);

        var batch = new List<IncomingDlqMessage>(520);
        var baseTime = DateTimeOffset.UtcNow.AddMinutes(-10);

        // 250 DatabaseTimeoutException
        for (var i = 0; i < 250; i++)
        {
            var payload = Encoding.UTF8.GetBytes(
                new OrderPlaced($"order-{i % 10:D3}", $"cust-{i % 50:D3}", 10m + i, baseTime.AddSeconds(i)).ToJson());
            batch.Add(MakeMessage(testGroup, 0, 10_000 + i, "DatabaseTimeoutException",
                $"Connection timeout after {5000 + (i % 25)}ms to postgres:5432", payload, baseTime.AddSeconds(i)));
        }

        // 120 Missing customerId
        for (var i = 0; i < 120; i++)
        {
            var payload = Encoding.UTF8.GetBytes(
                new OrderPlaced($"order-{i % 10:D3}", "", 20m + i, baseTime.AddSeconds(i)).ToJson());
            batch.Add(MakeMessage(testGroup, 1, 20_000 + i, "InvalidOrderException",
                "customerId is required.", payload, baseTime.AddSeconds(i)));
        }

        // 100 Negative amount
        for (var i = 0; i < 100; i++)
        {
            var payload = Encoding.UTF8.GetBytes(
                new OrderPlaced($"order-{i % 10:D3}", $"cust-{i % 20:D3}", -(1m + i), baseTime.AddSeconds(i)).ToJson());
            batch.Add(MakeMessage(testGroup, 2, 30_000 + i, "InvalidOrderException",
                $"amount must be positive but was -{1 + i}.00.", payload, baseTime.AddSeconds(i)));
        }

        // 50 Invalid JSON
        for (var i = 0; i < 50; i++)
        {
            batch.Add(MakeMessage(testGroup, 0, 40_000 + i, "JsonException",
                $"'t' is an invalid start of a property name. BytePositionInLine: {i + 2}.",
                Encoding.UTF8.GetBytes($"{{ invalid json #{i}"), baseTime.AddSeconds(i)));
        }

        try
        {
            var summary1 = await sut.IngestAndGroupAsync(batch, CancellationToken.None);
            Assert.Equal(520, summary1.Received);
            Assert.Equal(520, summary1.NewlyIngested);
            Assert.Equal(0, summary1.DuplicatesSkipped);
            Assert.Equal(4, summary1.IncidentsCreated);

            var incidents = await db.Incidents
                .AsNoTracking()
                .Where(i => i.ConsumerGroup == testGroup)
                .OrderByDescending(i => i.MessageCount)
                .ToListAsync();

            Assert.Equal(4, incidents.Count);
            Assert.Equal([250, 120, 100, 50], incidents.Select(i => i.MessageCount).ToArray());

            var incidentIds = incidents.Select(i => i.Id).ToList();
            var linkedFailureIds = await db.IncidentMessages
                .AsNoTracking()
                .Where(im => incidentIds.Contains(im.IncidentId))
                .Select(im => im.FailureId)
                .ToListAsync();

            Assert.Equal(520, linkedFailureIds.Count);
            Assert.Equal(batch.Select(b => b.FailureId).ToHashSet(), linkedFailureIds.ToHashSet());

            // Idempotent re-ingestion must skip all 520 and create 0 new incidents.
            var summary2 = await sut.IngestAndGroupAsync(batch, CancellationToken.None);
            Assert.Equal(0, summary2.NewlyIngested);
            Assert.Equal(520, summary2.DuplicatesSkipped);
            Assert.Equal(0, summary2.IncidentsCreated);
            Assert.Equal(0, summary2.IncidentsUpdated);
        }
        finally
        {
            // Clean up synthetic test data so the DB stays clean for real experiments.
            var failureIds = batch.Select(b => b.FailureId).ToList();
            await db.IncidentMessages.Where(im => failureIds.Contains(im.FailureId)).ExecuteDeleteAsync();
            await db.DlqMessages.Where(m => failureIds.Contains(m.FailureId)).ExecuteDeleteAsync();
            await db.Incidents.Where(i => i.ConsumerGroup == testGroup).ExecuteDeleteAsync();
        }
    }

    private static IncomingDlqMessage MakeMessage(
        string group,
        int partition,
        long offset,
        string errorType,
        string errorMessage,
        byte[] payload,
        DateTimeOffset failedAt)
    {
        var failureId = FailureIdentity.Compute($"test.{group}", partition, offset);
        return new IncomingDlqMessage(
            FailureId: failureId,
            DlqTopic: Topics.OrdersDlq,
            DlqPartition: partition,
            DlqOffset: offset,
            KafkaKey: $"order-{offset % 5:D3}",
            Payload: payload,
            Headers: new Dictionary<string, string>
            {
                [DlqHeaders.ErrorType] = errorType,
                [DlqHeaders.ErrorMessage] = errorMessage,
            },
            ErrorType: errorType,
            ErrorTypeFull: $"KafkaLab.Shared.{errorType}",
            ErrorMessage: errorMessage,
            SourceTopic: Topics.Orders,
            SourcePartition: partition,
            SourceOffset: offset,
            SourceTimestamp: failedAt,
            RetryCount: errorType == "DatabaseTimeoutException" ? 2 : 0,
            FailedAt: failedAt,
            ConsumerGroup: group,
            LineageRootId: failureId,
            ReplayGeneration: 0);
    }
}
