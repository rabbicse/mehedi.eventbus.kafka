namespace Mehedi.EventBus.Kafka.Sample.Api;

/// <summary>
/// Handles the event when this app's consumer group reads it back from Kafka. A real app would update a read model,
/// send an email or start the next step of a process here.
/// </summary>
public sealed partial class OrderCreatedHandler(ReceivedEventStore store, ILogger<OrderCreatedHandler> logger)
    : IIntegrationEventHandler<OrderCreatedIntegrationEvent>
{
    public Task HandleAsync(OrderCreatedIntegrationEvent @event, ConsumeContext context, CancellationToken cancellationToken)
    {
        LogReceived(logger, @event.EventId, context.Message.Key, context.Message.Position);
        store.Add(@event);
        return Task.CompletedTask;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Order event {EventId} for customer {CustomerId} received at {Position}")]
    private static partial void LogReceived(ILogger logger, Guid eventId, string customerId, string? position);
}
