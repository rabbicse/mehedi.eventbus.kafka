namespace Mehedi.EventBus.Kafka.UnitTests;

public sealed record OrderPlaced(string OrderNumber, decimal Amount) : IntegrationEvent;
