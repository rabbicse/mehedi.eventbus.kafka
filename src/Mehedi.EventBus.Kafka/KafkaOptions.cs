using System.ComponentModel.DataAnnotations;

namespace Mehedi.EventBus.Kafka;

/// <summary>How to reach Kafka (configuration section <c>Kafka</c> by convention).</summary>
public sealed class KafkaOptions
{
    /// <summary>Comma-separated <c>host:port</c> list, such as <c>localhost:9092</c>.</summary>
    [Required]
    public string BootstrapServers { get; set; } = string.Empty;

    /// <summary>Names this application in broker logs and metrics.</summary>
    public string? ClientId { get; set; }

    /// <summary>
    /// Any other librdkafka setting for both producer and consumers, such as <c>security.protocol</c> or
    /// <c>sasl.mechanisms</c>. See https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md.
    /// </summary>
    public Dictionary<string, string> Settings { get; set; } = [];

    /// <summary>How long the producer keeps trying to deliver one message before failing it.</summary>
    public TimeSpan DeliveryTimeout { get; set; } = TimeSpan.FromSeconds(30);
}
