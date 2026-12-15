using System.ComponentModel.DataAnnotations;

namespace KafkaLab.Infrastructure.Options;

public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    [Required(AllowEmptyStrings = false)]
    public string BootstrapServers { get; set; } = "localhost:9092,localhost:9094,localhost:9096";

    /// <summary>
    /// Dedicated investigation consumer group used by the MCP server so production
    /// consumer group offsets (e.g. "payments") are never read or modified.
    /// </summary>
    [Required(AllowEmptyStrings = false)]
    public string InvestigationGroupId { get; set; } = "dlq-investigator";

    [Range(500, 30_000)]
    public int AdminTimeoutMs { get; set; } = 5_000;

    [Range(200, 10_000)]
    public int ConsumeTimeoutMs { get; set; } = 1_000;
}

public sealed class DatabaseOptions
{
    public const string SectionName = "Database";

    [Required(AllowEmptyStrings = false)]
    public string ConnectionString { get; set; } =
        "Host=localhost;Port=5432;Database=kafkalab_recovery;Username=kafkalab;Password=kafkalab_dev";
}
