using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaLab.Infrastructure.Kafka;
using KafkaLab.Infrastructure.Options;
using KafkaLab.McpServer.Models;
using KafkaLab.Shared;
using Microsoft.Extensions.Options;

namespace KafkaLab.McpServer.Services;

public interface IKafkaInvestigationService
{
    Task<GetDlqMessagesResult> GetDlqMessagesAsync(int maxMessages, int? partition, long? fromOffset, CancellationToken ct);
    Task<AckDlqMessagesResult> AckDlqMessagesAsync(string cursorToken, CancellationToken ct);
    Task<OriginalMessageResult> GetOriginalMessageAsync(string topic, int partition, long offset, CancellationToken ct);
    Task<TopicConfigResult> GetTopicConfigAsync(string topic, CancellationToken ct);
    Task<ConsumerLagResult> GetConsumerLagAsync(string groupId, string? topic, CancellationToken ct);
    Task<MessageHeadersResult> GetMessageHeadersAsync(string topic, int partition, long offset, CancellationToken ct);
}

public sealed class KafkaInvestigationService(
    IKafkaClientFactory clientFactory,
    IOptions<KafkaOptions> options,
    ILogger<KafkaInvestigationService> logger) : IKafkaInvestigationService
{
    private const int MaxBatchLimit = 500;
    private readonly KafkaOptions _options = options.Value;

    public Task<GetDlqMessagesResult> GetDlqMessagesAsync(
        int maxMessages,
        int? partition,
        long? fromOffset,
        CancellationToken ct)
    {
        if (maxMessages is < 1 or > MaxBatchLimit)
            throw new ArgumentOutOfRangeException(nameof(maxMessages), $"maxMessages must be between 1 and {MaxBatchLimit}.");
        if (fromOffset is < 0)
            throw new ArgumentOutOfRangeException(nameof(fromOffset), "fromOffset must be >= 0.");
        if (fromOffset.HasValue && !partition.HasValue)
            throw new ArgumentException("partition is required when fromOffset is specified.", nameof(partition));

        return Task.Run(() => ReadDlqBatch(maxMessages, partition, fromOffset, ct), ct);
    }

    public Task<AckDlqMessagesResult> AckDlqMessagesAsync(string cursorToken, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(cursorToken))
            throw new ArgumentException("cursorToken is required.", nameof(cursorToken));

        List<PartitionOffsetCursor> cursors;
        try
        {
            var json = Encoding.UTF8.GetString(Convert.FromBase64String(cursorToken));
            cursors = JsonSerializer.Deserialize<List<PartitionOffsetCursor>>(json) ?? [];
        }
        catch (Exception ex) when (ex is FormatException or JsonException)
        {
            throw new ArgumentException("Invalid cursorToken format.", nameof(cursorToken), ex);
        }

        if (cursors.Count == 0)
            throw new ArgumentException("cursorToken contains no offsets to commit.", nameof(cursorToken));

        return Task.Run(() =>
        {
            using var consumer = clientFactory.CreateInvestigationConsumer();
            var tpos = cursors.Select(c => new TopicPartitionOffset(Topics.OrdersDlq, c.Partition, c.NextOffset)).ToList();
            consumer.Commit(tpos);
            consumer.Close();
            logger.LogInformation("Committed {Count} partition cursor(s) for investigation group {GroupId}",
                tpos.Count, _options.InvestigationGroupId);
            return new AckDlqMessagesResult(_options.InvestigationGroupId, cursors);
        }, ct);
    }

    public Task<OriginalMessageResult> GetOriginalMessageAsync(string topic, int partition, long offset, CancellationToken ct)
    {
        ValidateTopicAllowed(topic);
        if (partition < 0) throw new ArgumentOutOfRangeException(nameof(partition), "partition must be >= 0.");
        if (offset < 0) throw new ArgumentOutOfRangeException(nameof(offset), "offset must be >= 0.");

        return Task.Run(() => LookupOriginalMessage(topic, partition, offset, ct), ct);
    }

    public async Task<TopicConfigResult> GetTopicConfigAsync(string topic, CancellationToken ct)
    {
        ValidateTopicAllowed(topic);

        using var admin = clientFactory.CreateAdminClient();
        var timeout = TimeSpan.FromMilliseconds(_options.AdminTimeoutMs);
        var meta = admin.GetMetadata(topic, timeout);
        var topicMeta = meta.Topics.FirstOrDefault(t => t.Topic == topic)
                        ?? throw new InvalidOperationException($"Topic '{topic}' was not found in cluster metadata.");

        if (topicMeta.Error.IsError)
            throw new InvalidOperationException($"Metadata error for '{topic}': {topicMeta.Error.Reason}");

        var partitions = topicMeta.Partitions
            .OrderBy(p => p.PartitionId)
            .Select(p => new PartitionReplicaInfo(p.PartitionId, p.Leader, p.Replicas, p.InSyncReplicas))
            .ToList();

        var configs = new Dictionary<string, string>(StringComparer.Ordinal);
        var desc = await admin.DescribeConfigsAsync([new ConfigResource { Type = ResourceType.Topic, Name = topic }]);
        foreach (var entry in desc.SelectMany(r => r.Entries.Values))
        {
            if (entry.Value is not null)
                configs[entry.Name] = entry.Value;
        }

        return new TopicConfigResult(topic, partitions.Count, partitions, configs);
    }

    public async Task<ConsumerLagResult> GetConsumerLagAsync(string groupId, string? topic, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(groupId))
            throw new ArgumentException("groupId is required.", nameof(groupId));

        var targetTopic = string.IsNullOrWhiteSpace(topic) ? Topics.Orders : topic;
        ValidateTopicAllowed(targetTopic);

        using var admin = clientFactory.CreateAdminClient();
        using var seekConsumer = clientFactory.CreateDirectSeekConsumer();
        var timeout = TimeSpan.FromMilliseconds(_options.AdminTimeoutMs);

        var meta = admin.GetMetadata(targetTopic, timeout);
        var topicMeta = meta.Topics.FirstOrDefault(t => t.Topic == targetTopic)
                        ?? throw new InvalidOperationException($"Topic '{targetTopic}' not found.");

        var topicPartitions = topicMeta.Partitions
            .OrderBy(p => p.PartitionId)
            .Select(p => new TopicPartition(targetTopic, p.PartitionId))
            .ToList();

        var groupDesc = await admin.DescribeConsumerGroupsAsync([groupId]);
        var state = groupDesc.ConsumerGroupDescriptions.FirstOrDefault()?.State.ToString() ?? "Unknown";

        var offsetsResult = await admin.ListConsumerGroupOffsetsAsync(
            [new ConsumerGroupTopicPartitions(groupId, topicPartitions)]);
        var committedMap = offsetsResult
            .SelectMany(g => g.Partitions)
            .ToDictionary(p => p.Partition.Value, p => p.Offset.Value);

        var lagList = new List<PartitionLagInfo>(topicPartitions.Count);
        long totalLag = 0;

        foreach (var tp in topicPartitions)
        {
            ct.ThrowIfCancellationRequested();
            var wm = seekConsumer.QueryWatermarkOffsets(tp, timeout);
            var committed = committedMap.TryGetValue(tp.Partition.Value, out var c) && c >= 0 ? c : 0;
            var lag = Math.Max(0, wm.High.Value - committed);
            totalLag += lag;
            lagList.Add(new PartitionLagInfo(targetTopic, tp.Partition.Value, committed, wm.High.Value, lag));
        }

        return new ConsumerLagResult(groupId, state, totalLag, lagList);
    }

    public async Task<MessageHeadersResult> GetMessageHeadersAsync(string topic, int partition, long offset, CancellationToken ct)
    {
        var original = await GetOriginalMessageAsync(topic, partition, offset, ct);
        return new MessageHeadersResult(
            original.Available,
            original.UnavailableReason,
            original.Topic,
            original.Partition,
            original.Offset,
            original.Headers);
    }

    private GetDlqMessagesResult ReadDlqBatch(int maxMessages, int? partition, long? fromOffset, CancellationToken ct)
    {
        using var admin = clientFactory.CreateAdminClient();
        var timeout = TimeSpan.FromMilliseconds(_options.AdminTimeoutMs);
        var meta = admin.GetMetadata(Topics.OrdersDlq, timeout);
        var topicMeta = meta.Topics.FirstOrDefault(t => t.Topic == Topics.OrdersDlq)
                        ?? throw new InvalidOperationException($"Topic '{Topics.OrdersDlq}' not found.");

        var allPartitions = topicMeta.Partitions
            .Select(p => new TopicPartition(Topics.OrdersDlq, p.PartitionId))
            .OrderBy(p => p.Partition.Value)
            .ToList();

        if (partition.HasValue)
        {
            allPartitions = allPartitions.Where(p => p.Partition.Value == partition.Value).ToList();
            if (allPartitions.Count == 0)
                throw new ArgumentOutOfRangeException(nameof(partition), $"Partition {partition.Value} does not exist on {Topics.OrdersDlq}.");
        }

        using var consumer = clientFactory.CreateInvestigationConsumer();
        var committed = consumer.Committed(allPartitions, timeout)
            .ToDictionary(x => x.Partition.Value, x => x.Offset);

        var startPositions = new List<TopicPartitionOffset>(allPartitions.Count);
        var nextOffsets = new Dictionary<int, long>();
        var highWatermarks = new Dictionary<int, long>();

        foreach (var tp in allPartitions)
        {
            var wm = consumer.QueryWatermarkOffsets(tp, timeout);
            highWatermarks[tp.Partition.Value] = wm.High.Value;

            Offset start;
            if (fromOffset.HasValue)
                start = new Offset(fromOffset.Value);
            else if (committed.TryGetValue(tp.Partition.Value, out var c) && c != Offset.Unset)
                start = c;
            else
                start = Offset.Beginning;

            startPositions.Add(new TopicPartitionOffset(tp, start));
            if (start.Value >= 0) nextOffsets[tp.Partition.Value] = start.Value;
        }

        consumer.Assign(startPositions);

        var messages = new List<DlqMessageDto>(Math.Min(maxMessages, 100));
        var eofPartitions = new HashSet<int>();
        var consumeTimeout = TimeSpan.FromMilliseconds(_options.ConsumeTimeoutMs);

        while (messages.Count < maxMessages && eofPartitions.Count < allPartitions.Count && !ct.IsCancellationRequested)
        {
            var cr = consumer.Consume(consumeTimeout);
            if (cr is null) break;

            if (cr.IsPartitionEOF)
            {
                eofPartitions.Add(cr.Partition.Value);
                continue;
            }

            if (cr.Message is null) continue;

            messages.Add(DlqRecordMapper.Map(cr));
            nextOffsets[cr.Partition.Value] = cr.Offset.Value + 1;
        }

        consumer.Close();

        var cursors = nextOffsets
            .OrderBy(kv => kv.Key)
            .Select(kv => new PartitionOffsetCursor(kv.Key, kv.Value))
            .ToList();

        var hasMore = cursors.Any(c => highWatermarks.TryGetValue(c.Partition, out var hw) && c.NextOffset < hw);
        var token = cursors.Count > 0
            ? Convert.ToBase64String(Encoding.UTF8.GetBytes(JsonSerializer.Serialize(cursors)))
            : null;

        logger.LogInformation("Read {Count} DLQ message(s) (hasMore={HasMore}) using group {GroupId}",
            messages.Count, hasMore, _options.InvestigationGroupId);

        return new GetDlqMessagesResult(messages, messages.Count, hasMore, cursors, token);
    }

    private OriginalMessageResult LookupOriginalMessage(string topic, int partition, long offset, CancellationToken ct)
    {
        using var consumer = clientFactory.CreateDirectSeekConsumer();
        var timeout = TimeSpan.FromMilliseconds(_options.AdminTimeoutMs);
        var tp = new TopicPartition(topic, partition);
        var wm = consumer.QueryWatermarkOffsets(tp, timeout);

        if (offset < wm.Low.Value)
        {
            return new OriginalMessageResult(false,
                $"Offset {offset} is below log start offset {wm.Low.Value} (likely expired due to retention).",
                topic, partition, offset, wm.Low.Value, wm.High.Value, null, null, null,
                new Dictionary<string, string>());
        }

        if (offset >= wm.High.Value)
        {
            return new OriginalMessageResult(false,
                $"Offset {offset} is >= high watermark {wm.High.Value} (record does not exist).",
                topic, partition, offset, wm.Low.Value, wm.High.Value, null, null, null,
                new Dictionary<string, string>());
        }

        consumer.Assign(new TopicPartitionOffset(tp, offset));
        var deadline = DateTime.UtcNow + timeout;

        while (DateTime.UtcNow < deadline && !ct.IsCancellationRequested)
        {
            var cr = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (cr is null || cr.IsPartitionEOF || cr.Message is null) continue;
            if (cr.Offset.Value < offset) continue;

            var key = cr.Message.Key is { Length: > 0 } k ? Encoding.UTF8.GetString(k) : null;
            var val = cr.Message.Value is { Length: > 0 } v ? Encoding.UTF8.GetString(v) : null;
            var headers = DlqRecordMapper.DecodeHeaders(cr.Message.Headers);
            var ts = new DateTimeOffset(cr.Message.Timestamp.UtcDateTime, TimeSpan.Zero);

            consumer.Close();
            return new OriginalMessageResult(true, null, topic, partition, offset, wm.Low.Value, wm.High.Value,
                key, val, ts, headers);
        }

        consumer.Close();
        return new OriginalMessageResult(false, "Timed out waiting for broker response.",
            topic, partition, offset, wm.Low.Value, wm.High.Value, null, null, null,
            new Dictionary<string, string>());
    }

    private static void ValidateTopicAllowed(string topic)
    {
        if (!Topics.IsAllowed(topic))
            throw new ArgumentException($"Topic '{topic}' is not in the allow-list ({string.Join(", ", Topics.Allowed)}).", nameof(topic));
    }
}
