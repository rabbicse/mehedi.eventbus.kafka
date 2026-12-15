namespace Mehedi.EventBus.Kafka.UnitTests;

public class KafkaConsumerConfigTests
{
    [Fact]
    public void Keeps_values()
    {
        var config = new KafkaConsumerConfig("localhost:9092", "orders", "billing", "api-1");

        config.KafkaConnectionString.Should().Be("localhost:9092");
        config.TopicName.Should().Be("orders");
        config.ConsumerGroup.Should().Be("billing");
        config.InstanceId.Should().Be("api-1");
    }

    public static TheoryData<string?, string?, string?, string?, string> MissingValues => new()
    {
        { null, "t", "g", "i", "kafkaConnectionString" },
        { " ", "t", "g", "i", "kafkaConnectionString" },
        { "b", "", "g", "i", "topicName" },
        { "b", "t", null, "i", "consumerGroup" },
        { "b", "t", "g", "\t", "instanceId" },
    };

    [Theory]
    [MemberData(nameof(MissingValues))]
    public void Rejects_missing_values(string? servers, string? topic, string? group, string? instance, string parameter)
    {
        var act = () => new KafkaConsumerConfig(servers!, topic!, group!, instance!);
        act.Should().Throw<ArgumentException>().WithParameterName(parameter);
    }
}
