using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Mehedi.EventBus.Kafka;

public static class EventBusBuilderExtensions
{
    /// <summary>Uses Kafka as the transport: registers the producer as <see cref="IEventProducer"/>.</summary>
    public static EventBusBuilder AddKafka(this EventBusBuilder bus, Action<KafkaOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(bus);
        ArgumentNullException.ThrowIfNull(configure);

        bus.Services.AddOptions<KafkaOptions>().Configure(configure).ValidateDataAnnotations().ValidateOnStart();
        return AddKafkaCore(bus);
    }

    /// <summary>Uses Kafka as the transport, configured from <paramref name="section"/> (for example <c>configuration.GetSection("Kafka")</c>).</summary>
    public static EventBusBuilder AddKafka(this EventBusBuilder bus, IConfiguration section)
    {
        ArgumentNullException.ThrowIfNull(bus);
        ArgumentNullException.ThrowIfNull(section);

        bus.Services.AddOptions<KafkaOptions>().Bind(section).ValidateDataAnnotations().ValidateOnStart();
        return AddKafkaCore(bus);
    }

    /// <summary>
    /// Runs a consumer group as a hosted service. Call it once per group; handlers come from the bus registrations.
    /// </summary>
    public static EventBusBuilder AddKafkaConsumer(this EventBusBuilder bus, Action<KafkaConsumerOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(bus);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new KafkaConsumerOptions();
        configure(options);
        if (string.IsNullOrWhiteSpace(options.GroupId) || options.Topics.Count == 0)
        {
            throw new ArgumentException("A Kafka consumer needs a GroupId and at least one topic.", nameof(configure));
        }

        bus.Services.AddSingleton<IHostedService>(sp => new KafkaConsumerService(
            sp.GetRequiredService<IOptions<KafkaOptions>>().Value,
            options,
            sp.GetRequiredService<IMessageDispatcher>(),
            sp.GetRequiredService<IEventProducer>(),
            sp.GetService<TimeProvider>() ?? TimeProvider.System,
            sp.GetRequiredService<ILogger<KafkaConsumerService>>()));
        return bus;
    }

    private static EventBusBuilder AddKafkaCore(EventBusBuilder bus)
    {
        bus.Services.TryAddSingleton<KafkaEventProducer>();
        bus.Services.TryAddSingleton<IEventProducer>(sp => sp.GetRequiredService<KafkaEventProducer>());
        return bus;
    }
}
