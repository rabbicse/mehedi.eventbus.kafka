using System.Diagnostics;
using Confluent.Kafka;
using Mehedi.EventBus.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Mehedi.EventBus.Kafka;

/// <summary>
/// Sends messages to Kafka. String keys keep every message about one entity on one partition, in order. The producer is
/// idempotent and waits for all in-sync replicas, so a retried send is never written twice.
/// </summary>
public sealed partial class KafkaEventProducer : IEventProducer, IDisposable
{
    private readonly IProducer<string, byte[]> _producer;
    private readonly ILogger<KafkaEventProducer> _logger;
    private int _disposed;

    public KafkaEventProducer(IOptions<KafkaOptions> options, ILogger<KafkaEventProducer> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        _logger = logger;
        var settings = options.Value;

        var config = new ProducerConfig(new Dictionary<string, string>(settings.Settings))
        {
            BootstrapServers = settings.BootstrapServers,
            ClientId = settings.ClientId,
            EnableIdempotence = true,
            Acks = Acks.All,
            MessageTimeoutMs = (int)settings.DeliveryTimeout.TotalMilliseconds,
        };

        _producer = new ProducerBuilder<string, byte[]>(config)
            .SetErrorHandler((_, error) => LogProducerError(_logger, error.Code, error.Reason))
            .Build();
    }

    public async Task PublishAsync(OutgoingMessage message, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);

        // Continue the trace the message was staged in (an outbox row), or the current one.
        var parent = TraceContext.TryGetParent(message.Headers, out var stored) ? stored : Activity.Current?.Context ?? default;
        using var activity = EventBusDiagnostics.ActivitySource.StartActivity($"publish {message.EventName}", ActivityKind.Producer, parent);
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.operation.type", "send");
        activity?.SetTag("messaging.destination.name", message.Topic);
        activity?.SetTag("messaging.message.id", message.EventId.ToString());
        activity?.SetTag("messaging.kafka.message.key", message.Key);

        var traceParent = activity?.Id ?? (message.Headers.TryGetValue(EventHeaders.TraceParent, out var original) ? original : null);

        try
        {
            var result = await _producer.ProduceAsync(
                message.Topic,
                new Message<string, byte[]>
                {
                    Key = message.Key,
                    Value = message.Payload.ToArray(),
                    Headers = KafkaHeaders.For(message, traceParent),
                },
                cancellationToken).ConfigureAwait(false);

            activity?.SetTag("messaging.destination.partition.id", result.Partition.Value.ToString(System.Globalization.CultureInfo.InvariantCulture));
            activity?.SetTag("messaging.kafka.offset", result.Offset.Value);
        }
        catch (ProduceException<string, byte[]> exception)
        {
            activity?.SetStatus(ActivityStatusCode.Error, exception.Error.Reason);
            throw new EventBusException(
                $"Kafka did not accept {message.EventName} {message.EventId} for '{message.Topic}': {exception.Error.Reason}", exception);
        }
    }

    public void Dispose()
    {
        // DI may dispose it twice: once as KafkaEventProducer and once through the IEventProducer registration.
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        try
        {
            _producer.Flush(TimeSpan.FromSeconds(5));
        }
        finally
        {
            _producer.Dispose();
        }
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "Kafka producer error {Code}: {Reason}")]
    private static partial void LogProducerError(ILogger logger, ErrorCode code, string reason);
}
