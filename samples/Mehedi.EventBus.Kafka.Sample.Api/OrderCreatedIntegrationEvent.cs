namespace Mehedi.EventBus.Kafka.Sample.Api;

/// <summary>
/// An integration event. It inherits <see cref="IntegrationEvent.EventId"/> and <see cref="IntegrationEvent.OccurredOnUtc"/>,
/// and its wire name travels in the <c>event-name</c> header, so a consumer needs no reference to this assembly:
/// any record with the same name and shape will do.
/// </summary>
[EventName("sample.order-created.v1")]
public sealed record OrderCreatedIntegrationEvent(string CustomerId, decimal Amount) : IntegrationEvent;
