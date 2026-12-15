using System.Text;
using Confluent.Kafka;
using KafkaLab.Domain;
using KafkaLab.Infrastructure.Kafka;
using KafkaLab.Infrastructure.Options;
using KafkaLab.McpServer.Services;
using KafkaLab.Shared;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace KafkaLab.McpServer.Tests;

public class DlqRecordMapperTests
{
    private static ConsumeResult<byte[], byte[]> MakeConsumeResult(
        string key,
        byte[] value,
        Headers? headers,
        int dlqPartition = 1,
        long dlqOffset = 42)
    {
        return new ConsumeResult<byte[], byte[]>
        {
            Topic = Topics.OrdersDlq,
            Partition = new Partition(dlqPartition),
            Offset = new Offset(dlqOffset),
            Message = new Message<byte[], byte[]>
            {
                Key = Encoding.UTF8.GetBytes(key),
                Value = value,
                Headers = headers ?? new Headers(),
                Timestamp = new Timestamp(new DateTime(2026, 12, 15, 5, 0, 0, DateTimeKind.Utc)),
            },
        };
    }

    [Fact]
    public void Map_extracts_all_dlq_headers_and_preserves_failure_id()
    {
        var expectedFailureId = FailureIdentity.Compute(Topics.Orders, 2, 19);
        var headers = new Headers
        {
            { DlqHeaders.FailureId, Encoding.UTF8.GetBytes(expectedFailureId) },
            { DlqHeaders.ErrorType, Encoding.UTF8.GetBytes("DatabaseTimeoutException") },
            { DlqHeaders.ErrorTypeFull, Encoding.UTF8.GetBytes("KafkaLab.Shared.DatabaseTimeoutException") },
            { DlqHeaders.ErrorMessage, Encoding.UTF8.GetBytes("Connection timeout") },
            { DlqHeaders.SourceTopic, Encoding.UTF8.GetBytes(Topics.Orders) },
            { DlqHeaders.SourcePartition, Encoding.UTF8.GetBytes("2") },
            { DlqHeaders.SourceOffset, Encoding.UTF8.GetBytes("19") },
            { DlqHeaders.RetryCount, Encoding.UTF8.GetBytes("2") },
            { DlqHeaders.FailedAt, Encoding.UTF8.GetBytes("2026-12-15T05:00:00+00:00") },
            { DlqHeaders.ConsumerGroup, Encoding.UTF8.GetBytes("payments") },
            { DlqHeaders.LineageRootId, Encoding.UTF8.GetBytes("root-123") },
            { DlqHeaders.ReplayGeneration, Encoding.UTF8.GetBytes("1") },
        };

        var cr = MakeConsumeResult("order-005", Encoding.UTF8.GetBytes("""{"orderId":"order-005"}"""), headers);
        var dto = DlqRecordMapper.Map(cr);

        Assert.Equal(expectedFailureId, dto.FailureId);
        Assert.Equal("order-005", dto.KafkaKey);
        Assert.True(dto.PayloadIsUtf8);
        Assert.Equal("DatabaseTimeoutException", dto.ErrorType);
        Assert.Equal("KafkaLab.Shared.DatabaseTimeoutException", dto.ErrorTypeFull);
        Assert.Equal(Topics.Orders, dto.SourceTopic);
        Assert.Equal(2, dto.SourcePartition);
        Assert.Equal(19, dto.SourceOffset);
        Assert.Equal(2, dto.RetryCount);
        Assert.Equal("payments", dto.ConsumerGroup);
        Assert.Equal("root-123", dto.LineageRootId);
        Assert.Equal(1, dto.ReplayGeneration);
    }

    [Fact]
    public void Map_derives_deterministic_failure_id_when_header_missing_for_legacy_records()
    {
        var headers = new Headers
        {
            { DlqHeaders.SourceTopic, Encoding.UTF8.GetBytes(Topics.Orders) },
            { DlqHeaders.SourcePartition, Encoding.UTF8.GetBytes("0") },
            { DlqHeaders.SourceOffset, Encoding.UTF8.GetBytes("7") },
        };

        var dto = DlqRecordMapper.Map(MakeConsumeResult("order-001", "{bad"u8.ToArray(), headers));
        Assert.Equal(FailureIdentity.Compute(Topics.Orders, 0, 7), dto.FailureId);
        Assert.Equal(dto.FailureId, dto.LineageRootId);
    }

    [Fact]
    public void Map_uses_dlq_fallback_identity_when_no_source_headers_exist()
    {
        var dto = DlqRecordMapper.Map(MakeConsumeResult("order-001", [0xFF, 0xFE], new Headers(), dlqPartition: 2, dlqOffset: 99));
        Assert.Equal(FailureIdentity.ComputeFromDlqFallback(Topics.OrdersDlq, 2, 99), dto.FailureId);
        Assert.False(dto.PayloadIsUtf8);
    }
}

public class KafkaInvestigationValidationTests
{
    private static KafkaInvestigationService CreateService() => new(
        new DummyFactory(),
        Options.Create(new KafkaOptions()),
        NullLogger<KafkaInvestigationService>.Instance);

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(501)]
    public async Task GetDlqMessages_rejects_out_of_bounds_maxMessages(int max)
    {
        var svc = CreateService();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => svc.GetDlqMessagesAsync(max, null, null, CancellationToken.None));
    }

    [Fact]
    public async Task GetDlqMessages_rejects_fromOffset_without_partition()
    {
        var svc = CreateService();
        await Assert.ThrowsAsync<ArgumentException>(() => svc.GetDlqMessagesAsync(10, null, 5, CancellationToken.None));
    }

    [Theory]
    [InlineData("not-allowed-topic")]
    [InlineData("__consumer_offsets")]
    [InlineData("")]
    public async Task GetTopicConfig_rejects_non_allowlisted_topics(string topic)
    {
        var svc = CreateService();
        await Assert.ThrowsAsync<ArgumentException>(() => svc.GetTopicConfigAsync(topic, CancellationToken.None));
    }

    [Fact]
    public async Task GetOriginalMessage_rejects_non_allowlisted_topic()
    {
        var svc = CreateService();
        await Assert.ThrowsAsync<ArgumentException>(() => svc.GetOriginalMessageAsync("secret-topic", 0, 0, CancellationToken.None));
    }

    [Fact]
    public async Task AckDlqMessages_rejects_malformed_cursor_token()
    {
        var svc = CreateService();
        await Assert.ThrowsAsync<ArgumentException>(() => svc.AckDlqMessagesAsync("not-base64!!!", CancellationToken.None));
    }

    private sealed class DummyFactory : IKafkaClientFactory
    {
        public IAdminClient CreateAdminClient() => throw new NotSupportedException();
        public IConsumer<byte[], byte[]> CreateInvestigationConsumer(string? groupIdOverride = null) => throw new NotSupportedException();
        public IConsumer<byte[], byte[]> CreateDirectSeekConsumer() => throw new NotSupportedException();
    }
}
