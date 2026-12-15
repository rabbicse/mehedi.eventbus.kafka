using Testcontainers.Kafka;

[assembly: AssemblyFixture(typeof(Mehedi.EventBus.Kafka.IntegrationTests.KafkaFixture))]

namespace Mehedi.EventBus.Kafka.IntegrationTests;

/// <summary>One Kafka broker in Docker for the whole test assembly. Each test uses its own topics and group.</summary>
public sealed class KafkaFixture : IAsyncLifetime
{
    private readonly KafkaContainer _container = new KafkaBuilder().WithImage("apache/kafka:4.3.1").Build();

    public string BootstrapServers => _container.GetBootstrapAddress();

    public ValueTask InitializeAsync() => new(_container.StartAsync());

    public ValueTask DisposeAsync() => _container.DisposeAsync();

    public static string NewTopic() => $"it-{Guid.NewGuid():N}";
}
