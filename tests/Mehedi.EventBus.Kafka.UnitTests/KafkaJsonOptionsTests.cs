using System.Text.Json;

namespace Mehedi.EventBus.Kafka.UnitTests;

public class KafkaJsonOptionsTests
{
    [Fact]
    public void Writes_camelCase_including_base_properties()
    {
        IntegrationEvent @event = new OrderPlaced("ORD-1", 12.5m);

        // The producer serializes with the runtime type, so derived properties are included.
        var json = JsonSerializer.Serialize(@event, @event.GetType(), KafkaJsonOptions.Options);

        json.Should().Contain("\"orderNumber\":\"ORD-1\"")
            .And.Contain("\"amount\":12.5")
            .And.Contain($"\"id\":\"{@event.Id}\"")
            .And.Contain("\"creationDate\":");
    }

    [Fact]
    public void Round_trips_id_creation_date_and_payload()
    {
        var original = new OrderPlaced("ORD-2", 99.99m);
        var json = JsonSerializer.Serialize(original, original.GetType(), KafkaJsonOptions.Options);

        var read = JsonSerializer.Deserialize(json, typeof(OrderPlaced), KafkaJsonOptions.Options);

        read.Should().Be(original);
    }

    [Fact]
    public void Reads_PascalCase_json_from_older_producers()
    {
        var id = Guid.NewGuid();
        var json = $$"""{"Id":"{{id}}","CreationDate":"2026-01-02T03:04:05Z","OrderNumber":"ORD-3","Amount":1}""";

        var read = (OrderPlaced)JsonSerializer.Deserialize(json, typeof(OrderPlaced), KafkaJsonOptions.Options)!;

        read.Id.Should().Be(id);
        read.OrderNumber.Should().Be("ORD-3");
        read.Amount.Should().Be(1m);
    }
}
