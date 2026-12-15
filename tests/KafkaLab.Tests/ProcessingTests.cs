using System.Text.Json;
using KafkaLab.Shared;

namespace KafkaLab.Tests;

public class OrderParserTests
{
    private static string Json(string orderId = "order-001", string customerId = "cust-1", string amount = "12.5") =>
        $$"""{"orderId":"{{orderId}}","customerId":"{{customerId}}","amount":{{amount}},"createdAt":"2026-01-01T10:00:00+00:00"}""";

    [Fact]
    public void Valid_payload_is_parsed()
    {
        var order = OrderParser.Parse(Json());
        Assert.Equal("order-001", order.OrderId);
        Assert.Equal(12.5m, order.Amount);
    }

    [Fact]
    public void Round_trip_through_ToJson_is_valid()
    {
        var original = new OrderPlaced("o-1", "c-1", 9.99m, DateTimeOffset.UtcNow);
        Assert.Equal(original, OrderParser.Parse(original.ToJson()));
    }

    [Theory]
    [InlineData("{ not json")]
    [InlineData("<xml/>")]
    public void Malformed_json_throws_JsonException(string payload) =>
        Assert.ThrowsAny<JsonException>(() => OrderParser.Parse(payload));

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("null")]
    public void Empty_or_null_payload_is_invalid(string? payload) =>
        Assert.Throws<InvalidOrderException>(() => OrderParser.Parse(payload));

    [Theory]
    [InlineData("-10.00")]
    [InlineData("0")]
    public void Non_positive_amount_is_invalid(string amount) =>
        Assert.Throws<InvalidOrderException>(() => OrderParser.Parse(Json(amount: amount)));

    [Fact]
    public void Blank_orderId_is_invalid() =>
        Assert.Throws<InvalidOrderException>(() => OrderParser.Parse(Json(orderId: " ")));

    [Fact]
    public void Missing_customerId_is_invalid() =>
        Assert.Throws<InvalidOrderException>(() =>
            OrderParser.Parse("""{"orderId":"o","amount":5,"createdAt":"2026-01-01T10:00:00+00:00"}"""));

    [Fact]
    public void Same_order_id_at_different_times_has_different_idempotency_keys()
    {
        var a = new OrderPlaced("o", "c", 1m, DateTimeOffset.UnixEpoch);
        var b = a with { CreatedAt = DateTimeOffset.UnixEpoch.AddSeconds(1) };
        Assert.NotEqual(a.IdempotencyKey, b.IdempotencyKey);
        Assert.Equal(a.IdempotencyKey, (a with { }).IdempotencyKey);
    }
}

public class ErrorClassifierTests
{
    [Theory]
    [MemberData(nameof(PermanentErrors))]
    public void Bad_data_errors_are_permanent(Exception ex) =>
        Assert.Equal(FailureKind.Permanent, ErrorClassifier.Classify(ex));

    public static TheoryData<Exception> PermanentErrors() => new()
    {
        new JsonException("bad"),
        new InvalidOrderException("bad"),
        new ArgumentNullException("x"),
    };

    [Fact]
    public void Transient_exception_is_transient() =>
        Assert.Equal(FailureKind.Transient, ErrorClassifier.Classify(new TransientProcessingException("blip")));

    [Fact]
    public void Unknown_exception_defaults_to_transient() =>
        Assert.Equal(FailureKind.Transient, ErrorClassifier.Classify(new InvalidOperationException()));
}

public class RetryPolicyTests
{
    [Fact]
    public void Backoff_doubles_each_attempt()
    {
        var policy = new RetryPolicy(3, TimeSpan.FromMilliseconds(200));
        Assert.Equal(TimeSpan.FromMilliseconds(200), policy.DelayAfter(1));
        Assert.Equal(TimeSpan.FromMilliseconds(400), policy.DelayAfter(2));
        Assert.Equal(TimeSpan.FromMilliseconds(800), policy.DelayAfter(3));
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(2, true)]
    [InlineData(3, false)] // third attempt was the last allowed one
    public void Transient_errors_are_retried_until_attempts_are_exhausted(int failedAttempt, bool expected) =>
        Assert.Equal(expected, new RetryPolicy(3).ShouldRetry(FailureKind.Transient, failedAttempt));

    [Fact]
    public void Permanent_errors_are_never_retried() =>
        Assert.False(new RetryPolicy(3).ShouldRetry(FailureKind.Permanent, 1));
}
