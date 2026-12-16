using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Testcontainers.Kafka;

[assembly: AssemblyFixture(typeof(Mehedi.EventBus.Kafka.FunctionalTests.SampleApiFactory))]

namespace Mehedi.EventBus.Kafka.FunctionalTests;

/// <summary>
/// Hosts the sample API in memory, wired to a real Kafka broker in Docker.
/// </summary>
public sealed class SampleApiFactory : WebApplicationFactory<Program>, IAsyncLifetime
{
    private readonly KafkaContainer _kafka = new KafkaBuilder("apache/kafka:4.3.1").Build();
    private readonly string _topic = $"ft-orders-{Guid.NewGuid():N}";

    public async ValueTask InitializeAsync() => await _kafka.StartAsync();

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseSetting("Kafka:BootstrapServers", _kafka.GetBootstrapAddress());
        builder.UseSetting("Kafka:Topic", _topic);
        builder.UseSetting("Kafka:ConsumerGroup", $"ft-{Guid.NewGuid():N}");
        builder.UseSetting("Kafka:InstanceId", "functional-tests");
    }

    public override async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();
        await _kafka.DisposeAsync();
    }
}
