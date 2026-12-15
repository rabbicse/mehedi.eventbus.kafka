namespace Mehedi.EventBus.Kafka.Sample.Api;

/// <summary>Bound from the "Kafka" configuration section.</summary>
public sealed class KafkaOptions
{
    public string BootstrapServers { get; set; } = "localhost:9092";
    public string Topic { get; set; } = "orders";
    public string ConsumerGroup { get; set; } = "sample-api";

    /// <summary>Written to the "sender" header for tracing. Defaults to the machine name.</summary>
    public string InstanceId { get; set; } = Environment.MachineName;
}
