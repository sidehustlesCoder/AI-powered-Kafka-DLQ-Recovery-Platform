using System.Text.Json;

namespace KafkaLab.Shared;

/// <summary>The payload is well-formed JSON but violates a business rule. Retrying can never fix it.</summary>
public sealed class InvalidOrderException(string message) : Exception(message);

/// <summary>A failure that may succeed on retry (e.g. a downstream service blip).</summary>
public sealed class TransientProcessingException(string message) : Exception(message);

/// <summary>Simulated database connection or query timeout during an outage window.</summary>
public sealed class DatabaseTimeoutException(string message) : Exception(message);

/// <summary>Simulated downstream HTTP/RPC service unavailability.</summary>
public sealed class DownstreamUnavailableException(string message) : Exception(message);

public enum FailureKind
{
    /// <summary>Retry with backoff; DLQ only after attempts are exhausted.</summary>
    Transient,

    /// <summary>Retrying is pointless; send straight to the DLQ.</summary>
    Permanent,
}

public static class ErrorClassifier
{
    /// <summary>
    /// Decides whether to retry. Bad data is permanent (the 10th retry sees the same bytes).
    /// Unknown exceptions default to Transient: retrying a few times is cheap, while wrongly
    /// dead-lettering a message that would have succeeded loses work.
    /// </summary>
    public static FailureKind Classify(Exception ex) => ex switch
    {
        JsonException => FailureKind.Permanent,
        InvalidOrderException => FailureKind.Permanent,
        ArgumentException => FailureKind.Permanent,
        TransientProcessingException => FailureKind.Transient,
        DatabaseTimeoutException => FailureKind.Transient,
        DownstreamUnavailableException => FailureKind.Transient,
        _ => FailureKind.Transient,
    };
}

public static class OrderParser
{
    /// <summary>
    /// Parses and validates a raw payload. Throws <see cref="JsonException"/> for malformed JSON and
    /// <see cref="InvalidOrderException"/> for business-rule violations (both permanent).
    /// </summary>
    public static OrderPlaced Parse(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
            throw new InvalidOrderException("Payload is empty.");

        var order = JsonSerializer.Deserialize<OrderPlaced>(json, OrderPlaced.JsonOptions)
                    ?? throw new InvalidOrderException("Payload deserialized to null.");

        Validate(order);
        return order;
    }

    public static void Validate(OrderPlaced order)
    {
        // Missing JSON properties yield nulls at runtime even though the type says non-null.
        if (string.IsNullOrWhiteSpace(order.OrderId))
            throw new InvalidOrderException("orderId is required.");
        if (string.IsNullOrWhiteSpace(order.CustomerId))
            throw new InvalidOrderException("customerId is required.");
        if (order.Amount <= 0)
            throw new InvalidOrderException($"amount must be positive but was {order.Amount}.");
        if (order.CreatedAt == default)
            throw new InvalidOrderException("createdAt is required.");
    }
}

/// <summary>Exponential backoff: 200ms, 400ms, 800ms... between attempts.</summary>
public sealed class RetryPolicy(int maxAttempts = 3, TimeSpan? baseDelay = null)
{
    public int MaxAttempts { get; } = maxAttempts;
    public TimeSpan BaseDelay { get; } = baseDelay ?? TimeSpan.FromMilliseconds(200);

    /// <param name="failedAttempt">1-based number of the attempt that just failed.</param>
    public TimeSpan DelayAfter(int failedAttempt) =>
        TimeSpan.FromTicks(BaseDelay.Ticks * (1L << (failedAttempt - 1)));

    public bool ShouldRetry(FailureKind kind, int failedAttempt) =>
        kind == FailureKind.Transient && failedAttempt < MaxAttempts;
}
