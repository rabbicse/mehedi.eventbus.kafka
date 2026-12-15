using Mehedi.EventBus;
using Microsoft.Extensions.Options;

namespace Mehedi.EventBus.Kafka.Sample.Api;

/// <summary>
/// Runs the Kafka consumer for the lifetime of the app.
/// </summary>
public sealed class OrderEventsConsumer(
    KafkaEventConsumer consumer,
    IOptions<KafkaOptions> options,
    ReceivedEventStore store,
    ILogger<OrderEventsConsumer> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        consumer.EventReceived += OnEventReceived;
        consumer.ExceptionThrown += (_, ex) => logger.LogError(ex, "Kafka consumer error");

        await consumer.Subscribe(options.Value.Topic);
        await consumer.StartConsumeAsync(stoppingToken);
    }

    private Task OnEventReceived(object sender, IntegrationEvent @event)
    {
        switch (@event)
        {
            case OrderCreatedIntegrationEvent order:
                logger.LogInformation("Order {OrderId} created for {CustomerId}: {Amount}",
                    order.Id, order.CustomerId, order.Amount);
                break;
            default:
                logger.LogWarning("Unhandled event type {EventType}", @event.GetType().Name);
                break;
        }

        store.Add(@event);
        return Task.CompletedTask;
    }
}
