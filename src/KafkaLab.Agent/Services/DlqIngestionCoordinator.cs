using KafkaLab.Agent.Options;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaLab.Agent.Services;

public sealed class DlqIngestionCoordinator(
    IMcpDlqClient mcpClient,
    IServiceScopeFactory scopeFactory,
    IOptions<AgentOptions> options,
    ILogger<DlqIngestionCoordinator> logger)
{
    private readonly AgentOptions _options = options.Value;

    public async Task<int> RunIngestionCycleAsync(CancellationToken ct)
    {
        var totalIngested = 0;

        while (!ct.IsCancellationRequested)
        {
            var batch = await mcpClient.GetDlqMessagesAsync(_options.BatchSize, ct);
            if (batch.Messages.Count == 0)
            {
                // Still ack if cursor moved past empty/already-skipped partitions.
                if (batch.CursorToken is not null && batch.HasMore)
                    await mcpClient.AckDlqMessagesAsync(batch.CursorToken, ct);
                break;
            }

            await using (var scope = scopeFactory.CreateAsyncScope())
            {
                var grouping = scope.ServiceProvider.GetRequiredService<IFailureGroupingService>();
                var summary = await grouping.IngestAndGroupAsync(batch.Messages, ct);
                totalIngested += summary.NewlyIngested;
            }

            // Ack ONLY after PostgreSQL commit succeeds; crash before ack => re-read => deduped by failure_id.
            if (batch.CursorToken is not null)
                await mcpClient.AckDlqMessagesAsync(batch.CursorToken, ct);

            if (!batch.HasMore)
                break;
        }

        if (totalIngested > 0)
            logger.LogInformation("Ingestion cycle complete: {Total} new DLQ messages persisted and grouped.", totalIngested);

        return totalIngested;
    }
}

public sealed class AgentWorker(
    DlqIngestionCoordinator coordinator,
    IOptions<AgentOptions> options,
    IHostApplicationLifetime lifetime,
    ILogger<AgentWorker> logger) : BackgroundService
{
    private readonly AgentOptions _options = options.Value;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("KafkaLab.Agent started (endpoint={Endpoint}, batchSize={BatchSize}, pollSeconds={Poll}).",
            _options.McpServerEndpoint, _options.BatchSize, _options.PollIntervalSeconds);

        do
        {
            try
            {
                await coordinator.RunIngestionCycleAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error during DLQ ingestion/grouping cycle.");
            }

            if (_options.RunOnce)
            {
                lifetime.StopApplication();
                break;
            }

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(_options.PollIntervalSeconds), stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
        while (!stoppingToken.IsCancellationRequested);
    }
}
