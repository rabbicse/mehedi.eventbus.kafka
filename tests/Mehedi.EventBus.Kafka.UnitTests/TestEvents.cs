namespace Mehedi.EventBus.Kafka.UnitTests;

[EventName("tests.thing-happened.v1")]
public sealed record ThingHappened(string Name) : IntegrationEvent;

/// <summary>A dispatcher that fails a set number of times, then succeeds.</summary>
public sealed class FlakyDispatcher(int failures) : IMessageDispatcher
{
    public int Calls { get; private set; }

    public Task<DispatchOutcome> DispatchAsync(IncomingMessage message, string consumerName, CancellationToken cancellationToken)
    {
        Calls++;
        return Calls <= failures
            ? throw new InvalidOperationException($"failure {Calls}")
            : Task.FromResult(DispatchOutcome.Handled);
    }
}

public sealed class RecordingProducer : IEventProducer
{
    public List<OutgoingMessage> Sent { get; } = [];

    public Task PublishAsync(OutgoingMessage message, CancellationToken cancellationToken = default)
    {
        Sent.Add(message);
        return Task.CompletedTask;
    }
}
