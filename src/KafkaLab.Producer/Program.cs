using Confluent.Kafka;
using KafkaLab.Shared;
using Microsoft.Extensions.Configuration;

// CLI flags map onto the "Producer:*" config section (see appsettings.json), so each can also
// be set through env vars, e.g. Producer__Count=50.
var config = LabConfig.Build(args, new Dictionary<string, string>
{
    ["--count"] = "Producer:Count",
    ["--rate-per-sec"] = "Producer:RatePerSec",
    ["--poison-every"] = "Producer:PoisonEvery",
    ["--poison-kinds"] = "Producer:PoisonKinds",
    ["--keys"] = "Producer:Keys",
});

var opts = config.GetSection("Producer").Get<ProducerOptions>() ?? new ProducerOptions();
var kafka = LabConfig.GetKafka(config);

if (opts.Count < 1 || opts.Keys < 1 || opts.RatePerSec < 0 || opts.PoisonEvery < 0)
{
    LabLog.Error("producer", "count/keys must be >= 1; rate-per-sec/poison-every must be >= 0.");
    return 2;
}

// Ctrl+C: stop producing, but still flush so already-queued messages are not lost.
using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true; // keep the process alive so we can flush below
    LabLog.Warn("producer", "Ctrl+C received: stopping and flushing...");
    cts.Cancel();
};

var producerConfig = new ProducerConfig
{
    BootstrapServers = kafka.BootstrapServers,
    ClientId = "lab-producer",
    // acks=all + min.insync.replicas=2 on the topic: a write is only acknowledged once 2 replicas have it.
    Acks = Acks.All,
    // Idempotence: broker de-duplicates producer retries, so a retry after a network blip can't create a duplicate.
    EnableIdempotence = true,
    CompressionType = CompressionType.Lz4,
    // Wait up to 20ms to batch records: small latency cost, much better throughput/compression.
    LingerMs = 20,
    // Fail a send after 30s instead of retrying forever (generous enough to survive a leader election).
    MessageTimeoutMs = 30_000,
};

using var producer = new ProducerBuilder<string, string>(producerConfig)
    .SetErrorHandler((_, e) => LabLog.Warn("producer", $"client error: {e.Reason} (fatal={e.IsFatal})"))
    .Build();

LabLog.Info("producer", $"bootstrap={kafka.BootstrapServers} topic={Topics.Orders} count={opts.Count} keys={opts.Keys} " +
                        $"rate={(opts.RatePerSec == 0 ? "unlimited" : opts.RatePerSec + "/s")} poisonEvery={opts.PoisonEvery}");

int delivered = 0, failed = 0, sent = 0, poisonCount = 0;
var rng = new Random();
var delay = opts.RatePerSec > 0 ? TimeSpan.FromSeconds(1.0 / opts.RatePerSec) : TimeSpan.Zero;

try
{
    for (var i = 1; i <= opts.Count && !cts.IsCancellationRequested; i++)
    {
        // Cycling through a small set of orderIds is what lets you see "same key => same partition".
        var orderId = $"order-{(i - 1) % opts.Keys + 1:D3}";
        var isPoison = opts.PoisonEvery > 0 && i % opts.PoisonEvery == 0;
        // Cycle through the requested poison kinds so the DLQ shows distinct failure groups.
        var poisonKinds = ParsePoisonKinds(opts.PoisonKinds);
        var value = isPoison
            ? BuildPoison(poisonKinds[poisonCount++ % poisonKinds.Length], orderId)
            : BuildOrder(orderId, rng);
        var label = isPoison ? "POISON" : "ok";

        try
        {
            // Produce() is async under the hood: the handler below runs when the broker acks (or gives up).
            producer.Produce(Topics.Orders, new Message<string, string> { Key = orderId, Value = value }, report =>
            {
                // The delivery report is the ONLY proof the broker stored the message; always inspect it.
                if (report.Error.IsError)
                {
                    Interlocked.Increment(ref failed);
                    LabLog.Error("producer", $"DELIVERY FAILED key={report.Message.Key} reason={report.Error.Reason} (code={report.Error.Code})");
                }
                else
                {
                    Interlocked.Increment(ref delivered);
                    LabLog.Ok("producer", $"{label,-6} topic={report.Topic} partition={report.Partition.Value} " +
                                          $"offset={report.Offset.Value} key={report.Message.Key}");
                }
            });
            sent++;
        }
        catch (ProduceException<string, string> ex)
        {
            // Thrown synchronously, e.g. local queue full. Counts as failed, never silently dropped.
            Interlocked.Increment(ref failed);
            LabLog.Error("producer", $"ENQUEUE FAILED key={orderId} reason={ex.Error.Reason}");
        }

        if (delay > TimeSpan.Zero)
        {
            try { await Task.Delay(delay, cts.Token); } catch (OperationCanceledException) { }
        }
    }
}
finally
{
    // Flush waits for outstanding delivery reports (and fires their handlers).
    var remaining = producer.Flush(TimeSpan.FromSeconds(15));
    if (remaining > 0)
        LabLog.Error("producer", $"{remaining} message(s) still undelivered after flush timeout.");
}

LabLog.Info("producer", $"done: enqueued={sent} delivered={delivered} failed={failed}");
return failed == 0 ? 0 : 1;

static string BuildOrder(string orderId, Random rng) =>
    new OrderPlaced(orderId, $"cust-{rng.Next(1, 100):D3}", Math.Round((decimal)(rng.NextDouble() * 200 + 5), 2), DateTimeOffset.UtcNow).ToJson();

static string[] ParsePoisonKinds(string? raw)
{
    if (string.IsNullOrWhiteSpace(raw) || raw.Equals("all", StringComparison.OrdinalIgnoreCase))
        return ["json", "negative", "missing-customer"];
    var parts = raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
    return parts.Length > 0 ? parts : ["json", "negative"];
}

static string BuildPoison(string kind, string orderId) => kind.ToLowerInvariant() switch
{
    "json" => "{ this is not valid json",                                                            // -> JsonException
    "missing-customer" => new OrderPlaced(orderId, "", 42.50m, DateTimeOffset.UtcNow).ToJson(),        // -> InvalidOrderException (customerId required)
    _ => new OrderPlaced(orderId, "cust-bad", -10.00m, DateTimeOffset.UtcNow).ToJson(),                // -> InvalidOrderException (amount <= 0)
};

internal sealed class ProducerOptions
{
    public int Count { get; set; } = 20;
    public int RatePerSec { get; set; } = 5; // slow enough to read the output; 0 = as fast as possible
    public int PoisonEvery { get; set; } = 0; // 0 = never
    public string PoisonKinds { get; set; } = "json,negative";
    public int Keys { get; set; } = 5;
}
