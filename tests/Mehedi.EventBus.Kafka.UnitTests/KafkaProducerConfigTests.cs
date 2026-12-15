namespace Mehedi.EventBus.Kafka.UnitTests;

public class KafkaProducerConfigTests
{
    [Fact]
    public void Keeps_values_and_uses_default_timeouts()
    {
        var config = new KafkaProducerConfig("localhost:9092", "orders", "api-1");

        config.KafkaConnectionString.Should().Be("localhost:9092");
        config.TopicName.Should().Be("orders");
        config.InstanceId.Should().Be("api-1");
        config.MessageTimeoutMs.Should().Be(30_000);
        config.SocketTimeoutMs.Should().Be(300_000);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void Rejects_missing_connection_string(string? value)
    {
        var act = () => new KafkaProducerConfig(value!, "orders", "api-1");
        act.Should().Throw<ArgumentException>().WithParameterName("kafkaConnectionString");
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void Rejects_missing_topic(string? value)
    {
        var act = () => new KafkaProducerConfig("localhost:9092", value!, "api-1");
        act.Should().Throw<ArgumentException>().WithParameterName("topicBaseName");
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void Rejects_missing_instance_id(string? value)
    {
        var act = () => new KafkaProducerConfig("localhost:9092", "orders", value!);
        act.Should().Throw<ArgumentException>().WithParameterName("instanceId");
    }

    [Fact]
    public void Is_a_value_type_record()
    {
        new KafkaProducerConfig("b", "t", "i").Should().Be(new KafkaProducerConfig("b", "t", "i"));
    }
}
