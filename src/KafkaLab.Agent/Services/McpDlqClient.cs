using System.Text;
using System.Text.Json;
using KafkaLab.Agent.Options;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;

namespace KafkaLab.Agent.Services;

public sealed record McpDlqBatch(
    IReadOnlyList<IncomingDlqMessage> Messages,
    bool HasMore,
    string? CursorToken);

public interface IMcpDlqClient
{
    Task<McpDlqBatch> GetDlqMessagesAsync(int maxMessages, CancellationToken ct);
    Task AckDlqMessagesAsync(string cursorToken, CancellationToken ct);
}

public sealed class McpDlqClient(
    IOptions<AgentOptions> options,
    ILogger<McpDlqClient> logger) : IMcpDlqClient
{
    private static readonly JsonSerializerOptions JsonOpts = new(JsonSerializerDefaults.Web);
    private readonly AgentOptions _options = options.Value;

    public async Task<McpDlqBatch> GetDlqMessagesAsync(int maxMessages, CancellationToken ct)
    {
        await using var client = await CreateClientAsync(ct);
        var result = await client.CallToolAsync(
            "get_dlq_messages",
            new Dictionary<string, object?> { ["maxMessages"] = maxMessages },
            cancellationToken: ct);

        var dto = Deserialize<McpGetDlqMessagesResponse>(result);
        var mapped = dto.Messages.Select(m => new IncomingDlqMessage(
            FailureId: m.FailureId,
            DlqTopic: m.DlqTopic,
            DlqPartition: m.DlqPartition,
            DlqOffset: m.DlqOffset,
            KafkaKey: m.KafkaKey,
            Payload: m.PayloadIsUtf8 ? Encoding.UTF8.GetBytes(m.Payload) : Convert.FromBase64String(m.Payload),
            Headers: m.Headers,
            ErrorType: m.ErrorType,
            ErrorTypeFull: m.ErrorTypeFull,
            ErrorMessage: m.ErrorMessage,
            SourceTopic: m.SourceTopic,
            SourcePartition: m.SourcePartition,
            SourceOffset: m.SourceOffset,
            SourceTimestamp: m.SourceTimestamp,
            RetryCount: m.RetryCount,
            FailedAt: m.FailedAt,
            ConsumerGroup: m.ConsumerGroup,
            LineageRootId: m.LineageRootId,
            ReplayGeneration: m.ReplayGeneration)).ToList();

        return new McpDlqBatch(mapped, dto.HasMore, dto.CursorToken);
    }

    public async Task AckDlqMessagesAsync(string cursorToken, CancellationToken ct)
    {
        await using var client = await CreateClientAsync(ct);
        var result = await client.CallToolAsync(
            "ack_dlq_messages",
            new Dictionary<string, object?> { ["cursorToken"] = cursorToken },
            cancellationToken: ct);

        if (result.IsError == true)
            throw new InvalidOperationException("ack_dlq_messages returned an MCP error.");

        logger.LogDebug("Acknowledged DLQ cursor via MCP server.");
    }

    private async Task<McpClient> CreateClientAsync(CancellationToken ct)
    {
        var transport = new HttpClientTransport(new HttpClientTransportOptions
        {
            Endpoint = new Uri(_options.McpServerEndpoint),
        });
        return await McpClient.CreateAsync(transport, cancellationToken: ct);
    }

    private static T Deserialize<T>(CallToolResult result)
    {
        if (result.IsError == true)
            throw new InvalidOperationException("MCP tool returned an error.");

        var text = result.Content.OfType<TextContentBlock>().FirstOrDefault()?.Text
                   ?? throw new InvalidOperationException("MCP tool returned no text content.");

        return JsonSerializer.Deserialize<T>(text, JsonOpts)
               ?? throw new InvalidOperationException($"Failed to deserialize {typeof(T).Name}.");
    }

    private sealed record McpDlqMessageItem(
        string FailureId,
        string DlqTopic,
        int DlqPartition,
        long DlqOffset,
        string? KafkaKey,
        string Payload,
        bool PayloadIsUtf8,
        string? ErrorType,
        string? ErrorTypeFull,
        string? ErrorMessage,
        string SourceTopic,
        int SourcePartition,
        long SourceOffset,
        DateTimeOffset? SourceTimestamp,
        int RetryCount,
        DateTimeOffset FailedAt,
        string? ConsumerGroup,
        string LineageRootId,
        int ReplayGeneration,
        Dictionary<string, string> Headers);

    private sealed record McpGetDlqMessagesResponse(
        List<McpDlqMessageItem> Messages,
        int Count,
        bool HasMore,
        string? CursorToken);
}
