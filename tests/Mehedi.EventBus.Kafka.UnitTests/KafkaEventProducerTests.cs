using Microsoft.Extensions.Logging.Abstractions;

namespace Mehedi.EventBus.Kafka.UnitTests;

public class KafkaEventProducerTests
{
    [Fact]
    public async Task Publishing_null_throws_without_touching_the_broker()
    {
        // No broker listens here; the client only connects when it has something to send.
        using var producer = new KafkaEventProducer(
            new KafkaProducerConfig("localhost:1", "orders", "unit-test"),
            NullLogger<KafkaEventProducer>.Instance);

        var act = () => producer.PublishAsync(null!, TestContext.Current.CancellationToken);

        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public void Implements_the_abstraction()
    {
        typeof(KafkaEventProducer).Should().Implement<IEventProducer>();
        typeof(KafkaEventConsumer).Should().Implement<IEventConsumer>();
    }

    [Fact]
    public void Consumer_can_be_created_and_disposed_twice()
    {
        var consumer = new KafkaEventConsumer(
            new KafkaConsumerConfig("localhost:1", "orders", "group", "unit-test"),
            NullLogger<KafkaEventConsumer>.Instance);

        consumer.Dispose();
        var act = consumer.Dispose;

        act.Should().NotThrow();
    }
}
