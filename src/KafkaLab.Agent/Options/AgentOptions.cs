using System.ComponentModel.DataAnnotations;

namespace KafkaLab.Agent.Options;

public sealed class AgentOptions
{
    public const string SectionName = "Agent";

    [Required, Url]
    public string McpServerEndpoint { get; set; } = "http://localhost:5100/mcp";

    [Range(1, 3600)]
    public int PollIntervalSeconds { get; set; } = 5;

    [Range(1, 500)]
    public int BatchSize { get; set; } = 100;

    public bool RunOnce { get; set; } = false;
}
