using Confluent.Kafka;

namespace Mehedi.EventBus.Kafka.UnitTests;

public class KeySerializationTests
{
    private static readonly SerializationContext KeyContext = new(MessageComponentType.Key, "orders");

    [Fact]
    public void Guid_key_is_written_as_its_16_raw_bytes()
    {
        var id = Guid.NewGuid();

        var bytes = new KeySerializer<Guid>().Serialize(id, KeyContext);

        bytes.Should().Equal(id.ToByteArray());
    }

    [Fact]
    public void Guid_key_round_trips()
    {
        var id = Guid.NewGuid();
        var bytes = new KeySerializer<Guid>().Serialize(id, KeyContext);

        var read = new GuidDeserializer().Deserialize(bytes, isNull: false, KeyContext);

        read.Should().Be(id);
    }

    [Fact]
    public void Other_key_types_are_written_as_json()
    {
        var bytes = new KeySerializer<string>().Serialize("abc", KeyContext);

        System.Text.Encoding.UTF8.GetString(bytes).Should().Be("\"abc\"");
    }

    [Fact]
    public void Factory_creates_a_guid_deserializer()
    {
        new KeyDeserializerFactory().Create<Guid>().Should().BeOfType<GuidDeserializer>();
    }

    [Fact]
    public void Factory_rejects_unsupported_key_types()
    {
        var act = () => new KeyDeserializerFactory().Create<string>();
        act.Should().Throw<ArgumentOutOfRangeException>();
    }
}
