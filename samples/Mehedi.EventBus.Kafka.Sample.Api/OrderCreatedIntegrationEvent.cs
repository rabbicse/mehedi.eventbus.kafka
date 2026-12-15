using Mehedi.EventBus;

namespace Mehedi.EventBus.Kafka.Sample.Api;

/// <summary>
/// An integration event. Inherit from <see cref="IntegrationEvent"/>: it carries the Id and CreationDate.
/// The consumer finds this type again from the message's "type" header, so the consuming app
/// must reference the assembly that defines it.
/// </summary>
public sealed record OrderCreatedIntegrationEvent(string CustomerId, decimal Amount) : IntegrationEvent;
