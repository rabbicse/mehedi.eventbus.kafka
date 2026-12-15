using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Mehedi.EventBus.Kafka.UnitTests;

public class RegistrationTests
{
    [Fact]
    public void Kafka_is_the_producer_behind_the_publisher()
    {
        var services = new ServiceCollection().AddLogging();
        services.AddEventBus(bus => bus.AddKafka(o => o.BootstrapServers = "localhost:9092"));
        using var provider = services.BuildServiceProvider();

        provider.GetRequiredService<IEventProducer>().Should().BeOfType<KafkaEventProducer>();
        provider.GetRequiredService<IEventPublisher>().Should().NotBeNull();
    }

    [Fact]
    public void Each_consumer_group_is_a_hosted_service()
    {
        var services = new ServiceCollection().AddLogging();
        services.AddEventBus(bus => bus
            .AddKafka(o => o.BootstrapServers = "localhost:9092")
            .AddKafkaConsumer(c => { c.GroupId = "a"; c.Topics = ["t1"]; })
            .AddKafkaConsumer(c => { c.GroupId = "b"; c.Topics = ["t2"]; }));
        using var provider = services.BuildServiceProvider();

        provider.GetServices<IHostedService>().OfType<KafkaConsumerService>().Select(s => s.GroupId).Should().Equal("a", "b");
    }

    [Theory]
    [InlineData("", "t")]
    [InlineData("group", null)]
    public void A_consumer_needs_a_group_and_a_topic(string group, string? topic)
    {
        var services = new ServiceCollection();

        var add = () => services.AddEventBus(bus => bus.AddKafkaConsumer(c =>
        {
            c.GroupId = group;
            c.Topics = topic is null ? [] : [topic];
        }));

        add.Should().Throw<ArgumentException>();
    }
}
