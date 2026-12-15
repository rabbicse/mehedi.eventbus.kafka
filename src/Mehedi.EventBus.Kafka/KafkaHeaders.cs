using System.Globalization;
using System.Text;
using Confluent.Kafka;

namespace Mehedi.EventBus.Kafka;

/// <summary>Converts between event bus header dictionaries and Kafka headers (UTF-8 strings).</summary>
public static class KafkaHeaders
{
    /// <summary>Headers added to a dead-lettered message.</summary>
    public const string DeadLetterError = "dlq-error";
    public const string DeadLetterErrorType = "dlq-error-type";
    public const string DeadLetterSourceTopic = "dlq-source-topic";
    public const string DeadLetterSourcePosition = "dlq-source-position";
    public const string DeadLetterConsumer = "dlq-consumer";
    public const string DeadLetterAttempts = "dlq-attempts";

    /// <summary>The Kafka headers of <paramref name="message"/>: its extra headers plus the standard event headers.</summary>
    public static Headers For(OutgoingMessage message, string? traceParent)
    {
        ArgumentNullException.ThrowIfNull(message);

        var headers = new Headers();
        foreach (var (key, value) in message.Headers)
        {
            if (key != EventHeaders.TraceParent)
            {
                headers.Add(key, Encoding.UTF8.GetBytes(value));
            }
        }

        if (traceParent is not null)
        {
            headers.Add(EventHeaders.TraceParent, Encoding.UTF8.GetBytes(traceParent));
        }

        headers.Add(EventHeaders.EventName, Encoding.UTF8.GetBytes(message.EventName));
        headers.Add(EventHeaders.EventId, Encoding.UTF8.GetBytes(message.EventId.ToString("D")));
        headers.Add(EventHeaders.OccurredOn, Encoding.UTF8.GetBytes(
            DateTime.SpecifyKind(message.OccurredOnUtc, DateTimeKind.Utc).ToString("O", CultureInfo.InvariantCulture)));
        return headers;
    }

    /// <summary>The headers of a received message as strings. When a header repeats, the last value wins.</summary>
    public static Dictionary<string, string> ToDictionary(Headers? headers)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        if (headers is null)
        {
            return result;
        }

        foreach (var header in headers)
        {
            result[header.Key] = Encoding.UTF8.GetString(header.GetValueBytes() ?? []);
        }

        return result;
    }
}
