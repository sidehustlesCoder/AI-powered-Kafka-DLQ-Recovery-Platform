using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using KafkaLab.Shared;

namespace KafkaLab.Domain.Grouping;

/// <summary>
/// Replaces volatile tokens (GUIDs, timestamps, byte positions, numbers, quoted literals, IPs)
/// with placeholders so identical failure causes produce the same normalized message.
/// </summary>
public static partial class ErrorMessageNormalizer
{
    public static string Normalize(string? message)
    {
        if (string.IsNullOrWhiteSpace(message)) return "<empty>";

        var s = message.Trim();
        s = GuidRegex().Replace(s, "<guid>");
        s = IsoTimestampRegex().Replace(s, "<timestamp>");
        s = IpPortRegex().Replace(s, "<host>");
        s = SingleQuotedRegex().Replace(s, "'<str>'");
        s = DoubleQuotedRegex().Replace(s, "\"<str>\"");
        s = NumberRegex().Replace(s, "<num>");
        s = WhitespaceRegex().Replace(s, " ");
        return s.ToLowerInvariant();
    }

    [GeneratedRegex(@"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")]
    private static partial Regex GuidRegex();

    [GeneratedRegex(@"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?")]
    private static partial Regex IsoTimestampRegex();

    [GeneratedRegex(@"\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b")]
    private static partial Regex IpPortRegex();

    [GeneratedRegex(@"'[^']*'")]
    private static partial Regex SingleQuotedRegex();

    [GeneratedRegex(@"""[^""]*""")]
    private static partial Regex DoubleQuotedRegex();

    [GeneratedRegex(@"(?<![a-zA-Z_])-?\d+(?:\.\d+)?")]
    private static partial Regex NumberRegex();

    [GeneratedRegex(@"\s+")]
    private static partial Regex WhitespaceRegex();
}

/// <summary>
/// Extracts a structural signature from a raw payload without leaking PII or individual values.
/// </summary>
public static class PayloadShapeClassifier
{
    public static string Classify(byte[]? payloadBytes)
    {
        if (payloadBytes is null || payloadBytes.Length == 0)
            return "empty";

        string text;
        try
        {
            text = new UTF8Encoding(false, true).GetString(payloadBytes);
        }
        catch (DecoderFallbackException)
        {
            return "binary";
        }

        if (string.IsNullOrWhiteSpace(text))
            return "empty";

        try
        {
            using var doc = JsonDocument.Parse(text);
            return doc.RootElement.ValueKind switch
            {
                JsonValueKind.Object => DescribeObjectShape(doc.RootElement, text),
                JsonValueKind.Array => "json-array",
                JsonValueKind.Null => "json-null",
                _ => $"json-{doc.RootElement.ValueKind.ToString().ToLowerInvariant()}",
            };
        }
        catch (JsonException)
        {
            return "invalid-json";
        }
    }

    private static string DescribeObjectShape(JsonElement obj, string rawJson)
    {
        var keys = obj.EnumerateObject()
            .Select(p => p.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();

        // Include deterministic validation rule hint when OrderParser rejects the object,
        // so "missing customerId" and "negative amount" form distinct incidents even though
        // both throw InvalidOrderException.
        var ruleHint = "valid";
        try
        {
            OrderParser.Parse(rawJson);
        }
        catch (InvalidOrderException ex)
        {
            ruleHint = ex.Message switch
            {
                var m when m.Contains("orderId", StringComparison.OrdinalIgnoreCase) => "rule:orderId",
                var m when m.Contains("customerId", StringComparison.OrdinalIgnoreCase) => "rule:customerId",
                var m when m.Contains("amount", StringComparison.OrdinalIgnoreCase) => "rule:amount",
                var m when m.Contains("createdAt", StringComparison.OrdinalIgnoreCase) => "rule:createdAt",
                _ => "rule:other",
            };
        }
        catch (JsonException)
        {
            ruleHint = "rule:json";
        }

        return $"json:{{{string.Join(",", keys)}}}|{ruleHint}";
    }
}

public sealed record FingerprintResult(
    string Fingerprint,
    string NormalizedMessage,
    string PayloadShape);

/// <summary>
/// Deterministic incident fingerprinting:
/// <c>sha256(sourceTopic | consumerGroup | errorTypeFullOrShort | normalizedErrorMessage | payloadShape)</c>.
/// </summary>
public static class FailureFingerprinter
{
    public static FingerprintResult Compute(
        string sourceTopic,
        string? consumerGroup,
        string? errorTypeFullOrShort,
        string? rawErrorMessage,
        byte[]? payloadBytes)
    {
        var normalized = ErrorMessageNormalizer.Normalize(rawErrorMessage);
        var shape = PayloadShapeClassifier.Classify(payloadBytes);
        var errType = string.IsNullOrWhiteSpace(errorTypeFullOrShort) ? "<unknown>" : errorTypeFullOrShort.Trim();
        var group = string.IsNullOrWhiteSpace(consumerGroup) ? "<unknown>" : consumerGroup.Trim();

        var input = $"{sourceTopic}|{group}|{errType}|{normalized}|{shape}";
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(input));
        return new FingerprintResult(
            Convert.ToHexString(hash).ToLowerInvariant(),
            normalized,
            shape);
    }
}
