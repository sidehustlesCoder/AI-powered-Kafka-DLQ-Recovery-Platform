using Confluent.Kafka;
using KafkaLab.Infrastructure.Options;
using Microsoft.Extensions.Options;

namespace KafkaLab.Infrastructure.Kafka;

public interface IKafkaClientFactory
{
    IAdminClient CreateAdminClient();
    IConsumer<byte[], byte[]> CreateInvestigationConsumer(string? groupIdOverride = null);
    IConsumer<byte[], byte[]> CreateDirectSeekConsumer();
}

public sealed class KafkaClientFactory(IOptions<KafkaOptions> options) : IKafkaClientFactory
{
    private readonly KafkaOptions _options = options.Value;

    public IAdminClient CreateAdminClient() =>
        new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = _options.BootstrapServers,
            ClientId = $"kafkalab-admin-{Environment.ProcessId}",
        }).Build();

    public IConsumer<byte[], byte[]> CreateInvestigationConsumer(string? groupIdOverride = null) =>
        new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = string.IsNullOrWhiteSpace(groupIdOverride) ? _options.InvestigationGroupId : groupIdOverride,
            ClientId = $"kafkalab-investigator-{Environment.ProcessId}",
            EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnablePartitionEof = true,
        }).Build();

    /// <summary>
    /// Group-less consumer used only for direct <c>Assign</c> + <c>Seek</c> lookups (e.g. reading an
    /// original message by partition/offset). Never joins a consumer group or commits offsets.
    /// </summary>
    public IConsumer<byte[], byte[]> CreateDirectSeekConsumer() =>
        new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = $"kafkalab-direct-{Guid.NewGuid():N}",
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            EnablePartitionEof = true,
        }).Build();
}
