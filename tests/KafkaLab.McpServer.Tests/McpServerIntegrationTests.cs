using System.Text.Json;
using KafkaLab.McpServer.Models;
using KafkaLab.Shared;
using Microsoft.AspNetCore.Mvc.Testing;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;

namespace KafkaLab.McpServer.Tests;

[Trait("Category", "Integration")]
public sealed class McpServerIntegrationTests(WebApplicationFactory<Program> factory)
    : IClassFixture<WebApplicationFactory<Program>>
{
    private static readonly JsonSerializerOptions JsonOpts = new(JsonSerializerDefaults.Web);

    private async Task<McpClient> CreateClientAsync()
    {
        var httpClient = factory.CreateClient();
        var transport = new HttpClientTransport(new HttpClientTransportOptions
        {
            Endpoint = new Uri(httpClient.BaseAddress!, "mcp"),
        }, httpClient);

        return await McpClient.CreateAsync(transport);
    }

    private static T DeserializeToolResult<T>(CallToolResult result)
    {
        Assert.NotEqual(true, result.IsError);
        var text = result.Content.OfType<TextContentBlock>().FirstOrDefault()?.Text
                   ?? throw new InvalidOperationException("Tool returned no text content.");
        return JsonSerializer.Deserialize<T>(text, JsonOpts)
               ?? throw new InvalidOperationException($"Failed to deserialize {typeof(T).Name} from: {text}");
    }

    [Fact]
    public async Task Lists_all_five_investigation_tools()
    {
        await using var client = await CreateClientAsync();
        var tools = await client.ListToolsAsync();
        var names = tools.Select(t => t.Name).ToHashSet(StringComparer.Ordinal);

        Assert.Contains("get_dlq_messages", names);
        Assert.Contains("ack_dlq_messages", names);
        Assert.Contains("get_original_message", names);
        Assert.Contains("get_topic_config", names);
        Assert.Contains("get_consumer_lag", names);
        Assert.Contains("get_message_headers", names);
        Assert.Contains("get_recent_failure_statistics", names);
        Assert.Contains("get_dlq_group_details", names);
    }

    [Fact]
    public async Task Get_recent_failure_statistics_and_group_details_succeed()
    {
        await using var client = await CreateClientAsync();

        var stats = DeserializeToolResult<RecentFailureStatisticsResult>(
            await client.CallToolAsync("get_recent_failure_statistics", new Dictionary<string, object?>
            {
                ["windowMinutes"] = 60,
            }));

        Assert.Equal(60, stats.WindowMinutes);
        Assert.True(stats.TotalMessages >= 0);

        var missing = DeserializeToolResult<DlqGroupDetailsResult>(
            await client.CallToolAsync("get_dlq_group_details", new Dictionary<string, object?>
            {
                ["incidentId"] = "INC-DOES-NOT-EXIST",
            }));

        Assert.False(missing.Found);
    }

    [Fact]
    public async Task Get_topic_config_returns_orders_and_dlq_metadata()
    {
        await using var client = await CreateClientAsync();

        var orders = DeserializeToolResult<TopicConfigResult>(
            await client.CallToolAsync("get_topic_config", new Dictionary<string, object?> { ["topic"] = Topics.Orders }));
        var dlq = DeserializeToolResult<TopicConfigResult>(
            await client.CallToolAsync("get_topic_config", new Dictionary<string, object?> { ["topic"] = Topics.OrdersDlq }));

        Assert.Equal(3, orders.PartitionCount);
        Assert.Equal("2", orders.Configs["min.insync.replicas"]);
        Assert.Equal(3, dlq.PartitionCount);
        Assert.Equal("2592000000", dlq.Configs["retention.ms"]);
    }

    [Fact]
    public async Task Get_dlq_messages_reads_without_altering_production_group_offsets()
    {
        await using var client = await CreateClientAsync();

        var lagBefore = DeserializeToolResult<ConsumerLagResult>(
            await client.CallToolAsync("get_consumer_lag", new Dictionary<string, object?>
            {
                ["groupId"] = "payments",
                ["topic"] = Topics.Orders,
            }));

        var dlqBatch = DeserializeToolResult<GetDlqMessagesResult>(
            await client.CallToolAsync("get_dlq_messages", new Dictionary<string, object?>
            {
                ["maxMessages"] = 50,
            }));

        Assert.True(dlqBatch.Count >= 0);

        if (dlqBatch.CursorToken is not null)
        {
            var ack = DeserializeToolResult<AckDlqMessagesResult>(
                await client.CallToolAsync("ack_dlq_messages", new Dictionary<string, object?>
                {
                    ["cursorToken"] = dlqBatch.CursorToken,
                }));
            Assert.Equal("dlq-investigator", ack.GroupId);
        }

        var lagAfter = DeserializeToolResult<ConsumerLagResult>(
            await client.CallToolAsync("get_consumer_lag", new Dictionary<string, object?>
            {
                ["groupId"] = "payments",
                ["topic"] = Topics.Orders,
            }));

        Assert.Equal(lagBefore.Partitions, lagAfter.Partitions);
    }

    [Fact]
    public async Task Get_original_message_reports_unavailable_for_out_of_range_offset()
    {
        await using var client = await CreateClientAsync();

        var missing = DeserializeToolResult<OriginalMessageResult>(
            await client.CallToolAsync("get_original_message", new Dictionary<string, object?>
            {
                ["topic"] = Topics.Orders,
                ["partition"] = 0,
                ["offset"] = 999_999_999L,
            }));

        Assert.False(missing.Available);
        Assert.Contains("high watermark", missing.UnavailableReason, StringComparison.OrdinalIgnoreCase);
    }
}
