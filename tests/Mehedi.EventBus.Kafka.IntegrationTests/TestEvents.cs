namespace Mehedi.EventBus.Kafka.IntegrationTests;

public sealed record OrderPlaced(string OrderNumber, decimal Amount) : IntegrationEvent;

public sealed record PaymentCaptured(Guid OrderId, string Currency, IReadOnlyList<string> Tags) : IntegrationEvent;
