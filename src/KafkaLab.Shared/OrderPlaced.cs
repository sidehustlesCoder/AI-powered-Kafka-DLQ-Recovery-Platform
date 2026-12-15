using System.Text.Json;

namespace KafkaLab.Shared;

/// <summary>The event published to the <see cref="Topics.Orders"/> topic.</summary>
public sealed record OrderPlaced(string OrderId, string CustomerId, decimal Amount, DateTimeOffset CreatedAt)
{
    /// <summary>Shared by producer and consumer so both agree on casing (camelCase).</summary>
    public static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public string ToJson() => JsonSerializer.Serialize(this, JsonOptions);

    /// <summary>
    /// Identity of one *delivery attempt's logical event*. OrderId alone is NOT enough: the producer
    /// deliberately reuses orderIds (--keys) to demo key-to-partition mapping, so different events
    /// share an orderId. Adding CreatedAt makes a broker redelivery of the SAME event collide
    /// while distinct events with the same orderId do not.
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore] // derived value; must not leak into the wire format
    public string IdempotencyKey => $"{OrderId}|{CreatedAt.UtcTicks}";
}
