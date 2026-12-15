using System.ComponentModel.DataAnnotations;

namespace Mehedi.EventBus.Kafka;

/// <summary>One consumer: a consumer group reading some topics. A service can run several.</summary>
public sealed class KafkaConsumerOptions
{
    /// <summary>The consumer group id. It is also the consumer name the inbox records events under.</summary>
    [Required]
    public string GroupId { get; set; } = string.Empty;

    /// <summary>The topics to read.</summary>
    [MinLength(1)]
    public List<string> Topics { get; set; } = [];

    /// <summary>
    /// Attempts per message before it is dead-lettered (1 = no retry). Retries happen in place, so later messages of the
    /// same partition wait: this keeps per-key order.
    /// </summary>
    [Range(1, 100)]
    public int MaxAttempts { get; set; } = 5;

    /// <summary>Wait before the second attempt; it doubles each attempt up to <see cref="MaxBackoff"/>.</summary>
    public TimeSpan InitialBackoff { get; set; } = TimeSpan.FromSeconds(1);

    public TimeSpan MaxBackoff { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Where a message goes after its last failed attempt. <c>{topic}</c> is replaced by the source topic.
    /// Set it to null to stop the consumer instead (the message is retried after a restart).
    /// </summary>
    public string? DeadLetterTopic { get; set; } = "{topic}.dlq";

    /// <summary>Where a new consumer group starts: <c>Earliest</c> (default) reads the whole topic.</summary>
    public Confluent.Kafka.AutoOffsetReset AutoOffsetReset { get; set; } = Confluent.Kafka.AutoOffsetReset.Earliest;

    /// <summary>Creates the topics (and dead-letter topics) at startup when they do not exist. Handy in development.</summary>
    public bool CreateMissingTopics { get; set; }

    /// <summary>Partitions for topics this consumer creates.</summary>
    [Range(1, 10_000)]
    public int TopicPartitions { get; set; } = 3;

    /// <summary>Replication factor for topics this consumer creates.</summary>
    [Range(1, 100)]
    public short TopicReplicationFactor { get; set; } = 1;

    internal string? DeadLetterTopicFor(string topic) => DeadLetterTopic?.Replace("{topic}", topic, StringComparison.Ordinal);
}
