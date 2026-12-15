using System.Collections.Concurrent;

namespace Mehedi.EventBus.Kafka.IntegrationTests;

/// <summary>
/// Subscribes a consumer, runs it in the background and records what it receives.
/// </summary>
public sealed class EventCollector : IAsyncDisposable
{
    private readonly KafkaEventConsumer _consumer;
    private readonly CancellationTokenSource _cts = new();
    private readonly ConcurrentQueue<IntegrationEvent> _events = new();
    private Task _run = Task.CompletedTask;

    public ConcurrentQueue<Exception> Errors { get; } = new();
    public IReadOnlyCollection<IntegrationEvent> Events => _events;
    public bool Stopped { get; private set; }

    private EventCollector(KafkaEventConsumer consumer)
    {
        _consumer = consumer;
        _consumer.EventReceived += (_, e) => { _events.Enqueue(e); return Task.CompletedTask; };
        _consumer.ExceptionThrown += (_, ex) => Errors.Enqueue(ex);
        _consumer.ConsumerStopped += _ => Stopped = true;
    }

    public static async Task<EventCollector> StartAsync(KafkaEventConsumer consumer, string topic)
    {
        var collector = new EventCollector(consumer);
        await consumer.Subscribe(topic);
        collector._run = consumer.StartConsumeAsync(collector._cts.Token);
        return collector;
    }

    /// <summary>Waits until at least <paramref name="count"/> events arrived, or fails after the timeout.</summary>
    public async Task<IReadOnlyList<IntegrationEvent>> WaitForAsync(int count, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(45));
        while (_events.Count < count)
        {
            if (DateTime.UtcNow > deadline)
                throw new TimeoutException(
                    $"Received {_events.Count} of {count} events. Errors: {string.Join(" | ", Errors.Select(e => e.Message))}");
            await Task.Delay(100);
        }
        return _events.ToList();
    }

    public async Task StopAsync()
    {
        await _cts.CancelAsync();
        try { await _run; } catch (OperationCanceledException) { }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        _consumer.Dispose();
        _cts.Dispose();
    }
}
