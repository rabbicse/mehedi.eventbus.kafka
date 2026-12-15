using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.Kafka;

[assembly: AssemblyFixture(typeof(Mehedi.EventBus.Kafka.IntegrationTests.KafkaFixture))]

namespace Mehedi.EventBus.Kafka.IntegrationTests;

/// <summary>
/// One Kafka broker in Docker for the whole test assembly. Each test uses its own topic and group.
/// </summary>
public sealed class KafkaFixture : IAsyncLifetime
{
    private readonly KafkaContainer _container = new KafkaBuilder().Build();

    public string BootstrapServers => _container.GetBootstrapAddress();

    public ValueTask InitializeAsync() => new(_container.StartAsync());
    public ValueTask DisposeAsync() => _container.DisposeAsync();

    public static string NewTopic() => $"it-{Guid.NewGuid():N}";

    public KafkaEventProducer CreateProducer(string topic, string instanceId = "producer") =>
        new(new KafkaProducerConfig(BootstrapServers, topic, instanceId), NullLogger<KafkaEventProducer>.Instance);

    public KafkaEventConsumer CreateConsumer(string topic, string? group = null, string instanceId = "consumer") =>
        new(new KafkaConsumerConfig(BootstrapServers, topic, group ?? $"g-{Guid.NewGuid():N}", instanceId),
            NullLogger<KafkaEventConsumer>.Instance);
}
