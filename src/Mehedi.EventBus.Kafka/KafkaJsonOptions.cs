using System.Text.Json;

namespace Mehedi.EventBus.Kafka;

/// <summary>
/// JSON settings shared by <see cref="KafkaEventProducer"/> and <see cref="KafkaEventConsumer"/>,
/// so a message is always read back with the same naming it was written with.
/// </summary>
internal static class KafkaJsonOptions
{
    public static readonly JsonSerializerOptions Options = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true
    };
}
