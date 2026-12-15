using System.Reflection;
using System.Text;
using Confluent.Kafka;
using KafkaLab.Domain;
using KafkaLab.Shared;
using Microsoft.Extensions.Configuration;

// CLI: --group <id>, --transient-failure-rate <0..1>, --simulate-db-outage <bool>. Env: Consumer__GroupId, ...
var config = LabConfig.Build(args, new Dictionary<string, string>
{
    ["--group"] = "Consumer:GroupId",
    ["--transient-failure-rate"] = "Consumer:TransientFailureRate",
    ["--processing-delay-ms"] = "Consumer:ProcessingDelayMs",
    ["--simulate-db-outage"] = "Consumer:SimulateDbOutage",
});

var opts = config.GetSection("Consumer").Get<ConsumerOptions>() ?? new ConsumerOptions();
var kafka = LabConfig.GetKafka(config);
var retry = new RetryPolicy(opts.MaxAttempts, TimeSpan.FromMilliseconds(opts.BaseRetryDelayMs));
var tag = $"consumer:{opts.GroupId}:{Environment.ProcessId}"; // pid distinguishes several consumers in one group

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true; // let the loop exit so Close() can run
    LabLog.Warn(tag, "Ctrl+C received: shutting down...");
    cts.Cancel();
};

var consumerConfig = new ConsumerConfig
{
    BootstrapServers = kafka.BootstrapServers,
    GroupId = opts.GroupId,
    ClientId = $"lab-consumer-{Environment.ProcessId}",
    // We commit ourselves, ONLY after the message is handled or safely in the DLQ. Auto-commit could
    // commit a message that is still mid-processing and lose it on a crash.
    EnableAutoCommit = false,
    // A brand-new group starts from the beginning, so "a different group gets all messages" is visible.
    AutoOffsetReset = AutoOffsetReset.Earliest,
    // Not needed for correctness; keeps rebalances quick so experiments feel responsive.
    SessionTimeoutMs = 10_000,
};

var dlqConfig = new ProducerConfig
{
    BootstrapServers = kafka.BootstrapServers,
    ClientId = $"lab-dlq-producer-{Environment.ProcessId}",
    // The DLQ is our last safety net: it must be as durable as the main topic.
    Acks = Acks.All,
    EnableIdempotence = true,
    MessageTimeoutMs = 15_000,
};

using var dlqProducer = new ProducerBuilder<string, string>(dlqConfig).Build();

using var consumer = new ConsumerBuilder<string, string>(consumerConfig)
    .SetPartitionsAssignedHandler((_, parts) =>
        LabLog.Event(tag, $"REBALANCE assigned  -> {Fmt(parts)}"))
    .SetPartitionsRevokedHandler((_, parts) =>
        LabLog.Event(tag, $"REBALANCE revoked   <- {Fmt(parts.Select(p => p.TopicPartition))}"))
    .SetPartitionsLostHandler((_, parts) =>
        LabLog.Event(tag, $"REBALANCE lost (no commit possible) <- {Fmt(parts.Select(p => p.TopicPartition))}"))
    .SetErrorHandler((_, e) => LabLog.Warn(tag, $"client error: {e.Reason}"))
    .Build();

consumer.Subscribe(Topics.Orders);
LabLog.Info(tag, $"started. bootstrap={kafka.BootstrapServers} group={opts.GroupId} transientFailureRate={opts.TransientFailureRate:P0}");

// Idempotency: in-memory only (lost on restart). It exists to show *why* handlers must tolerate
// redelivery; real systems persist this (DB unique key, etc.).
var processed = new HashSet<string>();
var rng = new Random();

try
{
    while (!cts.IsCancellationRequested)
    {
        ConsumeResult<string, string>? result;
        try
        {
            result = consumer.Consume(cts.Token);
        }
        catch (ConsumeException ex)
        {
            LabLog.Error(tag, $"consume error: {ex.Error.Reason}");
            continue;
        }
        if (result?.Message is null) continue;

        await HandleAsync(result);
    }
}
catch (OperationCanceledException) { /* normal Ctrl+C path */ }
finally
{
    // Close() commits nothing extra (auto-commit is off) but sends LeaveGroup, so the remaining
    // consumers rebalance immediately instead of waiting for the session timeout.
    consumer.Close();
    dlqProducer.Flush(TimeSpan.FromSeconds(5));
    LabLog.Info(tag, "left the group cleanly. bye.");
}

return 0;

// ---------------------------------------------------------------------------------------------

async Task HandleAsync(ConsumeResult<string, string> cr)
{
    var where = $"p={cr.Partition.Value} o={cr.Offset.Value} key={cr.Message.Key}";

    for (var attempt = 1; ; attempt++)
    {
        try
        {
            await ProcessAsync(cr, where);
            Commit(cr, where); // success: safe to move the group's offset past this message
            return;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var kind = ErrorClassifier.Classify(ex);

            if (retry.ShouldRetry(kind, attempt))
            {
                var wait = retry.DelayAfter(attempt);
                LabLog.Warn(tag, $"{where} attempt {attempt}/{retry.MaxAttempts} failed ({kind}: {ex.Message}); retrying in {wait.TotalMilliseconds:F0}ms");
                try { await Task.Delay(wait, cts.Token); }
                catch (OperationCanceledException) { return; } // shutting down: leave uncommitted -> redelivered later
                continue;
            }

            // Permanent, or transient but out of attempts. Either way: park it in the DLQ.
            var reason = kind == FailureKind.Permanent ? "permanent failure, no retry" : $"gave up after {attempt} attempts";
            LabLog.Error(tag, $"{where} {reason} ({ex.GetType().Name}: {ex.Message}) -> DLQ");

            if (await TrySendToDlqAsync(cr, ex, retriesPerformed: attempt - 1, where))
            {
                Commit(cr, where); // the failure is safely recorded, so the main stream may move on
            }
            else
            {
                // DLQ write failed: committing now would silently LOSE this message. Rewind to it so
                // the same consumer reads it again (its in-memory position is already past it).
                LabLog.Error(tag, $"{where} DLQ write FAILED: NOT committing; seeking back to retry.");
                consumer.Seek(cr.TopicPartitionOffset);
                try { await Task.Delay(TimeSpan.FromSeconds(2), cts.Token); } catch (OperationCanceledException) { }
            }
            return;
        }
    }
}

async Task ProcessAsync(ConsumeResult<string, string> cr, string where)
{
    // Order matters: parse/validate first so bad data fails permanently without ever hitting the
    // (simulated) flaky dependency.
    var order = OrderParser.Parse(cr.Message.Value);

    if (processed.Contains(order.IdempotencyKey))
    {
        LabLog.Info(tag, $"{where} duplicate skipped (already processed {order.IdempotencyKey})");
        return; // returning normally => caller commits; skipping a duplicate IS successful handling
    }

    if (opts.ProcessingDelayMs > 0) await Task.Delay(opts.ProcessingDelayMs, cts.Token); // makes interleaving between consumers visible

    if (opts.SimulateDbOutage)
        throw new DatabaseTimeoutException("Connection timeout after 5000ms to postgres:5432");

    if (rng.NextDouble() < opts.TransientFailureRate)
        throw new TransientProcessingException("simulated downstream timeout");

    // Mark as processed only AFTER success, otherwise a failed attempt would make its retry look like a duplicate.
    processed.Add(order.IdempotencyKey);
    LabLog.Ok(tag, $"{where} processed order {order.OrderId} customer={order.CustomerId} amount={order.Amount:F2}");
}

void Commit(ConsumeResult<string, string> cr, string where)
{
    try
    {
        consumer.Commit(cr); // commits offset+1 for this partition, synchronously
        LabLog.Info(tag, $"{where} committed (next offset {cr.Offset.Value + 1})");
    }
    catch (KafkaException ex)
    {
        // Typically means a rebalance took the partition away. The new owner will re-read from the last
        // committed offset: at-least-once delivery, which is exactly why the handler is idempotent.
        LabLog.Warn(tag, $"{where} commit failed: {ex.Error.Reason}");
    }
}

async Task<bool> TrySendToDlqAsync(ConsumeResult<string, string> cr, Exception ex, int retriesPerformed, string where)
{
    var failureId = FailureIdentity.Compute(cr.Topic, cr.Partition.Value, cr.Offset.Value);
    var headers = new Headers();

    // Preserve inbound headers (e.g. replay-*, traceparent) so replay lineage is never lost.
    var existingLineageRoot = (string?)null;
    var existingGeneration = 0;
    if (cr.Message.Headers is not null)
    {
        foreach (var h in cr.Message.Headers)
        {
            var val = h.GetValueBytes();
            if (h.Key == DlqHeaders.LineageRootId && val is not null)
                existingLineageRoot = Encoding.UTF8.GetString(val);
            else if (h.Key == DlqHeaders.ReplayGeneration && val is not null && int.TryParse(Encoding.UTF8.GetString(val), out var g))
                existingGeneration = g;
            else
                headers.Add(h.Key, val);
        }
    }

    var appVersion = Assembly.GetEntryAssembly()?.GetName().Version?.ToString() ?? "1.0.0";
    headers.Add(DlqHeaders.FailureId, Utf8(failureId));
    headers.Add(DlqHeaders.LineageRootId, Utf8(existingLineageRoot ?? failureId));
    headers.Add(DlqHeaders.ReplayGeneration, Utf8(existingGeneration.ToString()));
    headers.Add(DlqHeaders.ErrorMessage, Utf8(ex.Message));
    headers.Add(DlqHeaders.ErrorType, Utf8(ex.GetType().Name));
    headers.Add(DlqHeaders.ErrorTypeFull, Utf8(ex.GetType().FullName ?? ex.GetType().Name));
    headers.Add(DlqHeaders.SourceTopic, Utf8(cr.Topic));
    headers.Add(DlqHeaders.SourcePartition, Utf8(cr.Partition.Value.ToString()));
    headers.Add(DlqHeaders.SourceOffset, Utf8(cr.Offset.Value.ToString()));
    headers.Add(DlqHeaders.SourceTimestamp, Utf8(cr.Message.Timestamp.UtcDateTime.ToString("o")));
    headers.Add(DlqHeaders.RetryCount, Utf8(retriesPerformed.ToString()));
    headers.Add(DlqHeaders.FailedAt, Utf8(DateTimeOffset.UtcNow.ToString("o")));
    headers.Add(DlqHeaders.ConsumerGroup, Utf8(opts.GroupId));
    headers.Add(DlqHeaders.AppVersion, Utf8(appVersion));
    headers.Add(DlqHeaders.ConsumerHost, Utf8(Environment.MachineName));

    try
    {
        // Same key + value as the original, so a replay tool can re-publish it unchanged.
        var report = await dlqProducer.ProduceAsync(Topics.OrdersDlq, new Message<string, string>
        {
            Key = cr.Message.Key,
            Value = cr.Message.Value,
            Headers = headers,
        });
        LabLog.Warn(tag, $"{where} written to DLQ topic={report.Topic} partition={report.Partition.Value} offset={report.Offset.Value}");
        return true;
    }
    catch (ProduceException<string, string> dlqEx)
    {
        LabLog.Error(tag, $"{where} DLQ produce error: {dlqEx.Error.Reason}");
        return false;
    }
}

static byte[] Utf8(string s) => Encoding.UTF8.GetBytes(s);

static string Fmt(IEnumerable<TopicPartition> parts) =>
    parts.Any() ? string.Join(", ", parts.OrderBy(p => p.Partition.Value).Select(p => $"{p.Topic}[{p.Partition.Value}]")) : "(none)";

internal sealed class ConsumerOptions
{
    public string GroupId { get; set; } = "payments";
    public double TransientFailureRate { get; set; } = 0.2;
    public int MaxAttempts { get; set; } = 3;
    public int BaseRetryDelayMs { get; set; } = 200;
    public int ProcessingDelayMs { get; set; } = 100;
    public bool SimulateDbOutage { get; set; } = false;
}
