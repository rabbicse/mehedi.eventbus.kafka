using System.Diagnostics;
using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Mehedi.EventBus.Kafka;

/// <summary>
/// Runs one consumer group for the life of the application and hands every message to the <see cref="IMessageDispatcher"/>.
/// </summary>
/// <remarks>
/// <para>
/// Delivery is at least once. An offset is stored only after the message was handled, skipped, or dead-lettered, and
/// stored offsets are committed in the background. A crash before that means the message is delivered again, so
/// handlers must be idempotent (the inbox in Mehedi.EventBus.Outbox does that for you).
/// </para>
/// <para>
/// A failing message is retried in place with exponential backoff, so later messages of its partition wait and order
/// per key is kept. After the last attempt it goes to the dead-letter topic with the error in its headers.
/// </para>
/// </remarks>
public sealed partial class KafkaConsumerService(
    KafkaOptions kafka,
    KafkaConsumerOptions options,
    IMessageDispatcher dispatcher,
    IEventProducer deadLetterProducer,
    TimeProvider timeProvider,
    ILogger<KafkaConsumerService> logger) : BackgroundService
{
    /// <summary>The consumer group this service runs.</summary>
    public string GroupId => options.GroupId;

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        // Consume() blocks, so the loop gets a thread of its own instead of a thread-pool thread.
        Task.Factory.StartNew(() => RunAsync(stoppingToken), stoppingToken, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    private async Task RunAsync(CancellationToken stoppingToken)
    {
        if (options.CreateMissingTopics)
        {
            await CreateMissingTopicsAsync().ConfigureAwait(false);
        }

        var config = new ConsumerConfig(new Dictionary<string, string>(kafka.Settings))
        {
            BootstrapServers = kafka.BootstrapServers,
            ClientId = kafka.ClientId,
            GroupId = options.GroupId,
            AutoOffsetReset = options.AutoOffsetReset,
            EnableAutoCommit = true,        // commits the offsets stored below, in the background
            EnableAutoOffsetStore = false,  // ...and only those: an offset is stored after the message is done
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
        };

        using var consumer = new ConsumerBuilder<string, byte[]>(config)
            .SetErrorHandler((_, error) => LogConsumerError(logger, options.GroupId, error.Code, error.Reason))
            .Build();

        consumer.Subscribe(options.Topics);
        LogStarted(logger, options.GroupId, string.Join(", ", options.Topics));

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<string, byte[]>? result;
                try
                {
                    result = consumer.Consume(stoppingToken);
                }
                catch (ConsumeException exception) when (!exception.Error.IsFatal)
                {
                    LogConsumeFailed(logger, exception, options.GroupId, exception.Error.Reason);
                    continue;
                }

                if (result?.Message is null)
                {
                    continue;
                }

                await ProcessAsync(result, stoppingToken).ConfigureAwait(false);
                consumer.StoreOffset(result);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // shutting down
        }
        finally
        {
            consumer.Close(); // commits the stored offsets and leaves the group cleanly
        }
    }

    /// <summary>Handles one message: dispatch with retries, then dead-letter. Returns once the offset may be stored.</summary>
    internal async Task ProcessAsync(ConsumeResult<string, byte[]> result, CancellationToken stoppingToken)
    {
        var message = new IncomingMessage(
            result.Topic,
            result.Message.Key ?? string.Empty,
            result.Message.Value ?? [],
            KafkaHeaders.ToDictionary(result.Message.Headers))
        {
            Position = $"{result.Topic}[{result.Partition.Value}]@{result.Offset.Value}",
        };

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await dispatcher.DispatchAsync(message, options.GroupId, stoppingToken).ConfigureAwait(false);
                return;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception) when (attempt < options.MaxAttempts)
            {
                var delay = Backoff(attempt);
                LogRetrying(logger, exception, message.EventName, message.Position, attempt, delay.TotalMilliseconds);
                await Task.Delay(delay, timeProvider, stoppingToken).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                await DeadLetterAsync(message, exception, attempt, stoppingToken).ConfigureAwait(false);
                return;
            }
        }
    }

    private async Task DeadLetterAsync(IncomingMessage message, Exception exception, int attempts, CancellationToken stoppingToken)
    {
        var deadLetterTopic = options.DeadLetterTopicFor(message.Topic);
        if (deadLetterTopic is null)
        {
            LogStopping(logger, exception, message.EventName, message.Position);
            throw new EventBusException($"Giving up on {message.Position}; no dead-letter topic is configured.", exception);
        }

        var headers = new Dictionary<string, string>(message.Headers)
        {
            [KafkaHeaders.DeadLetterError] = Truncate(exception.Message, 1000),
            [KafkaHeaders.DeadLetterErrorType] = exception.GetType().FullName ?? exception.GetType().Name,
            [KafkaHeaders.DeadLetterSourceTopic] = message.Topic,
            [KafkaHeaders.DeadLetterSourcePosition] = message.Position ?? string.Empty,
            [KafkaHeaders.DeadLetterConsumer] = options.GroupId,
            [KafkaHeaders.DeadLetterAttempts] = attempts.ToString(CultureInfo.InvariantCulture),
        };

        var eventId = Guid.TryParse(headers.GetValueOrDefault(EventHeaders.EventId), out var id) ? id : Guid.Empty;
        var occurredOn = DateTime.TryParse(headers.GetValueOrDefault(EventHeaders.OccurredOn), CultureInfo.InvariantCulture,
            DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var at) ? at : timeProvider.GetUtcNow().UtcDateTime;

        // Keep trying until the dead letter is written: the offset must not move past a message that went nowhere.
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await deadLetterProducer.PublishAsync(
                    new OutgoingMessage(deadLetterTopic, message.Key, message.EventName ?? "unknown", eventId, occurredOn, message.Payload)
                    {
                        Headers = headers,
                    },
                    stoppingToken).ConfigureAwait(false);
                LogDeadLettered(logger, exception, message.EventName, message.Position, deadLetterTopic, attempts);
                return;
            }
            catch (Exception publishException) when (publishException is not OperationCanceledException)
            {
                LogDeadLetterFailed(logger, publishException, message.Position, deadLetterTopic);
                await Task.Delay(Backoff(attempt), timeProvider, stoppingToken).ConfigureAwait(false);
            }
        }
    }

    private async Task CreateMissingTopicsAsync()
    {
        var topics = options.Topics
            .Concat(options.Topics.Select(options.DeadLetterTopicFor).OfType<string>())
            .Distinct(StringComparer.Ordinal)
            .Select(name => new TopicSpecification
            {
                Name = name,
                NumPartitions = options.TopicPartitions,
                ReplicationFactor = options.TopicReplicationFactor,
            })
            .ToList();

        using var admin = new AdminClientBuilder(new AdminClientConfig(new Dictionary<string, string>(kafka.Settings))
        {
            BootstrapServers = kafka.BootstrapServers,
        }).Build();

        try
        {
            await admin.CreateTopicsAsync(topics).ConfigureAwait(false);
        }
        catch (CreateTopicsException exception)
        {
            foreach (var report in exception.Results.Where(r => r.Error.Code is not ErrorCode.NoError and not ErrorCode.TopicAlreadyExists))
            {
                LogTopicNotCreated(logger, report.Topic, report.Error.Reason);
            }
        }
    }

    private TimeSpan Backoff(int attempt)
    {
        var milliseconds = options.InitialBackoff.TotalMilliseconds * Math.Pow(2, Math.Min(attempt - 1, 20));
        return TimeSpan.FromMilliseconds(Math.Min(milliseconds, options.MaxBackoff.TotalMilliseconds));
    }

    private static string Truncate(string value, int length) => value.Length <= length ? value : value[..length];

    [LoggerMessage(Level = LogLevel.Information, Message = "Kafka consumer {GroupId} started on {Topics}")]
    private static partial void LogStarted(ILogger logger, string groupId, string topics);

    [LoggerMessage(Level = LogLevel.Error, Message = "Kafka consumer {GroupId} error {Code}: {Reason}")]
    private static partial void LogConsumerError(ILogger logger, string groupId, ErrorCode code, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka consumer {GroupId} could not read a message: {Reason}")]
    private static partial void LogConsumeFailed(ILogger logger, Exception exception, string groupId, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Handling {EventName} at {Position} failed (attempt {Attempt}); retrying in {DelayMs} ms")]
    private static partial void LogRetrying(ILogger logger, Exception exception, string? eventName, string? position, int attempt, double delayMs);

    [LoggerMessage(Level = LogLevel.Error, Message = "Dead-lettered {EventName} at {Position} to {DeadLetterTopic} after {Attempts} attempts")]
    private static partial void LogDeadLettered(ILogger logger, Exception exception, string? eventName, string? position, string deadLetterTopic, int attempts);

    [LoggerMessage(Level = LogLevel.Error, Message = "Could not dead-letter {Position} to {DeadLetterTopic}; retrying")]
    private static partial void LogDeadLetterFailed(ILogger logger, Exception exception, string? position, string deadLetterTopic);

    [LoggerMessage(Level = LogLevel.Critical, Message = "Giving up on {EventName} at {Position}; the consumer stops")]
    private static partial void LogStopping(ILogger logger, Exception exception, string? eventName, string? position);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Could not create topic {Topic}: {Reason}")]
    private static partial void LogTopicNotCreated(ILogger logger, string topic, string reason);
}
