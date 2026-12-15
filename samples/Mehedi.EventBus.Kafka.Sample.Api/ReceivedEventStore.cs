using System.Collections.Concurrent;
using Mehedi.EventBus;

namespace Mehedi.EventBus.Kafka.Sample.Api;

/// <summary>
/// Keeps the events this app has consumed, so the HTTP API (and the tests) can see them.
/// A real app would update a read model or call a handler here.
/// </summary>
public sealed class ReceivedEventStore
{
    private readonly ConcurrentDictionary<Guid, IntegrationEvent> _events = new();
    private long _published;

    public long Published => Interlocked.Read(ref _published);
    public long Received => _events.Count;

    public void MarkPublished() => Interlocked.Increment(ref _published);
    public void Add(IntegrationEvent @event) => _events[@event.Id] = @event;
    public bool TryGet(Guid id, out IntegrationEvent? @event) => _events.TryGetValue(id, out @event);
}
