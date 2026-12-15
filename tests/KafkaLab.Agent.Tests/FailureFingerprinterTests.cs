using System.Text;
using KafkaLab.Domain.Grouping;
using KafkaLab.Shared;

namespace KafkaLab.Agent.Tests;

public class FailureFingerprinterTests
{
    [Fact]
    public void Normalizer_replaces_volatile_tokens()
    {
        var a = ErrorMessageNormalizer.Normalize(
            "Timeout at 2026-12-15T10:00:00Z on 10.0.0.5:5432 for id 550e8400-e29b-41d4-a716-446655440000 after 5001ms");
        var b = ErrorMessageNormalizer.Normalize(
            "Timeout at 2026-12-15T11:22:33.123+00:00 on 192.168.1.9:5432 for id 12345678-1234-1234-1234-1234567890ab after 4998ms");

        Assert.Equal(a, b);
    }

    [Fact]
    public void Valid_orders_with_different_values_share_payload_shape_and_fingerprint()
    {
        var p1 = Encoding.UTF8.GetBytes(new OrderPlaced("order-001", "cust-010", 19.95m, DateTimeOffset.UtcNow).ToJson());
        var p2 = Encoding.UTF8.GetBytes(new OrderPlaced("order-099", "cust-088", 249.00m, DateTimeOffset.UtcNow.AddMinutes(5)).ToJson());

        var fp1 = FailureFingerprinter.Compute(Topics.Orders, "payments", "DatabaseTimeoutException", "Connection timeout after 5000ms", p1);
        var fp2 = FailureFingerprinter.Compute(Topics.Orders, "payments", "DatabaseTimeoutException", "Connection timeout after 5012ms", p2);

        Assert.Equal(fp1.Fingerprint, fp2.Fingerprint);
        Assert.Equal(fp1.PayloadShape, fp2.PayloadShape);
    }

    [Fact]
    public void Negative_amount_and_missing_customer_produce_distinct_fingerprints()
    {
        var negAmount = Encoding.UTF8.GetBytes(new OrderPlaced("order-001", "cust-1", -10m, DateTimeOffset.UtcNow).ToJson());
        var noCustomer = Encoding.UTF8.GetBytes(new OrderPlaced("order-001", "", 25m, DateTimeOffset.UtcNow).ToJson());

        var fp1 = FailureFingerprinter.Compute(Topics.Orders, "payments", "InvalidOrderException", "amount must be positive but was -10.00.", negAmount);
        var fp2 = FailureFingerprinter.Compute(Topics.Orders, "payments", "InvalidOrderException", "customerId is required.", noCustomer);

        Assert.NotEqual(fp1.Fingerprint, fp2.Fingerprint);
        Assert.Contains("rule:amount", fp1.PayloadShape);
        Assert.Contains("rule:customerId", fp2.PayloadShape);
    }

    [Fact]
    public void Malformed_json_with_different_byte_positions_collapses_to_one_fingerprint()
    {
        var fp1 = FailureFingerprinter.Compute(Topics.Orders, "payments", "JsonException",
            "'t' is an invalid start of a property name. LineNumber: 0 | BytePositionInLine: 2.", "{ bad"u8.ToArray());
        var fp2 = FailureFingerprinter.Compute(Topics.Orders, "payments", "JsonException",
            "'x' is an invalid start of a property name. LineNumber: 1 | BytePositionInLine: 14.", "{ also bad"u8.ToArray());

        Assert.Equal(fp1.Fingerprint, fp2.Fingerprint);
        Assert.Equal("invalid-json", fp1.PayloadShape);
    }
}
