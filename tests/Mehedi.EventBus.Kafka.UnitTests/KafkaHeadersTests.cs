using System.Text;
using Confluent.Kafka;

namespace Mehedi.EventBus.Kafka.UnitTests;

public class KafkaHeadersTests
{
    private static readonly Guid EventId = Guid.Parse("6f1c3a52-6d55-4d2c-9f3e-1d2a3b4c5d6e");

    private static OutgoingMessage Message(IReadOnlyDictionary<string, string>? headers = null) =>
        new("things", "key-1", "tests.thing-happened.v1", EventId, new DateTime(2026, 3, 4, 5, 6, 7, DateTimeKind.Utc), new byte[] { 1 })
        {
            Headers = headers ?? new Dictionary<string, string>(),
        };

    private static string Value(Headers headers, string key) => Encoding.UTF8.GetString(headers.GetLastBytes(key));

    [Fact]
    public void A_message_carries_the_standard_event_headers()
    {
        var headers = KafkaHeaders.For(Message(), traceParent: null);

        Value(headers, EventHeaders.EventName).Should().Be("tests.thing-happened.v1");
        Value(headers, EventHeaders.EventId).Should().Be("6f1c3a52-6d55-4d2c-9f3e-1d2a3b4c5d6e");
        Value(headers, EventHeaders.OccurredOn).Should().Be("2026-03-04T05:06:07.0000000Z");
        headers.TryGetLastBytes(EventHeaders.TraceParent, out _).Should().BeFalse();
    }

    [Fact]
    public void The_publish_span_replaces_the_stored_trace_parent_and_other_headers_are_kept()
    {
        var headers = KafkaHeaders.For(
            Message(new Dictionary<string, string> { [EventHeaders.TraceParent] = "stored", [EventHeaders.TraceState] = "a=1", ["custom"] = "x" }),
            traceParent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");

        Value(headers, EventHeaders.TraceParent).Should().Be("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
        headers.Count(h => h.Key == EventHeaders.TraceParent).Should().Be(1);
        Value(headers, EventHeaders.TraceState).Should().Be("a=1");
        Value(headers, "custom").Should().Be("x");
    }

    [Fact]
    public void Received_headers_become_strings_and_the_last_value_wins()
    {
        var headers = new Headers { { "a", "1"u8.ToArray() }, { "a", "2"u8.ToArray() }, { "b", [] } };

        KafkaHeaders.ToDictionary(headers).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "2", ["b"] = "" });
    }

    [Fact]
    public void No_headers_is_an_empty_dictionary() => KafkaHeaders.ToDictionary(null).Should().BeEmpty();
}
