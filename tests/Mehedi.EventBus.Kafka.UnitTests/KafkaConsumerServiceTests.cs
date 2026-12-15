using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Logging.Abstractions;

namespace Mehedi.EventBus.Kafka.UnitTests;

public class KafkaConsumerServiceTests
{
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;

    private static KafkaConsumerService Service(IMessageDispatcher dispatcher, IEventProducer producer, Action<KafkaConsumerOptions>? configure = null)
    {
        var options = new KafkaConsumerOptions
        {
            GroupId = "billing",
            Topics = ["things"],
            MaxAttempts = 3,
            InitialBackoff = TimeSpan.FromMilliseconds(1),
            MaxBackoff = TimeSpan.FromMilliseconds(2),
        };
        configure?.Invoke(options);
        return new KafkaConsumerService(
            new KafkaOptions { BootstrapServers = "unused:9092" }, options, dispatcher, producer, TimeProvider.System,
            NullLogger<KafkaConsumerService>.Instance);
    }

    private static ConsumeResult<string, byte[]> Result() => new()
    {
        Topic = "things",
        Partition = new Partition(2),
        Offset = new Offset(41),
        Message = new Message<string, byte[]>
        {
            Key = "customer-7",
            Value = Encoding.UTF8.GetBytes("{}"),
            Headers = new Headers
            {
                { EventHeaders.EventName, "tests.thing-happened.v1"u8.ToArray() },
                { EventHeaders.EventId, "6f1c3a52-6d55-4d2c-9f3e-1d2a3b4c5d6e"u8.ToArray() },
            },
        },
    };

    [Fact]
    public async Task A_message_that_is_handled_first_time_is_done()
    {
        var dispatcher = new FlakyDispatcher(failures: 0);
        var producer = new RecordingProducer();

        await Service(dispatcher, producer).ProcessAsync(Result(), _ct);

        dispatcher.Calls.Should().Be(1);
        producer.Sent.Should().BeEmpty();
    }

    [Fact]
    public async Task A_failing_message_is_retried_in_place_until_it_succeeds()
    {
        var dispatcher = new FlakyDispatcher(failures: 2);
        var producer = new RecordingProducer();

        await Service(dispatcher, producer).ProcessAsync(Result(), _ct);

        dispatcher.Calls.Should().Be(3);
        producer.Sent.Should().BeEmpty();
    }

    [Fact]
    public async Task After_the_last_attempt_the_message_is_dead_lettered_with_the_error()
    {
        var dispatcher = new FlakyDispatcher(failures: int.MaxValue);
        var producer = new RecordingProducer();

        await Service(dispatcher, producer).ProcessAsync(Result(), _ct);

        dispatcher.Calls.Should().Be(3);
        var dead = producer.Sent.Should().ContainSingle().Subject;
        dead.Topic.Should().Be("things.dlq");
        dead.Key.Should().Be("customer-7");
        dead.EventName.Should().Be("tests.thing-happened.v1");
        dead.EventId.Should().Be(Guid.Parse("6f1c3a52-6d55-4d2c-9f3e-1d2a3b4c5d6e"));
        dead.Payload.ToArray().Should().Equal(Encoding.UTF8.GetBytes("{}"));
        dead.Headers[KafkaHeaders.DeadLetterError].Should().Be("failure 3");
        dead.Headers[KafkaHeaders.DeadLetterErrorType].Should().Be(typeof(InvalidOperationException).FullName);
        dead.Headers[KafkaHeaders.DeadLetterSourcePosition].Should().Be("things[2]@41");
        dead.Headers[KafkaHeaders.DeadLetterConsumer].Should().Be("billing");
        dead.Headers[KafkaHeaders.DeadLetterAttempts].Should().Be("3");
    }

    [Fact]
    public async Task The_dead_letter_topic_name_can_be_changed()
    {
        var producer = new RecordingProducer();

        await Service(new FlakyDispatcher(int.MaxValue), producer, o => o.DeadLetterTopic = "dead.{topic}.letters").ProcessAsync(Result(), _ct);

        producer.Sent.Single().Topic.Should().Be("dead.things.letters");
    }

    [Fact]
    public async Task Without_a_dead_letter_topic_the_consumer_gives_up_loudly()
    {
        var process = () => Service(new FlakyDispatcher(int.MaxValue), new RecordingProducer(), o => o.DeadLetterTopic = null)
            .ProcessAsync(Result(), _ct);

        await process.Should().ThrowAsync<EventBusException>().WithMessage("*things[2]@41*");
    }

    [Fact]
    public async Task The_message_reaches_the_dispatcher_with_its_key_headers_and_position()
    {
        IncomingMessage? seen = null;
        var dispatcher = new CapturingDispatcher(m => seen = m);

        await Service(dispatcher, new RecordingProducer()).ProcessAsync(Result(), _ct);

        seen!.Key.Should().Be("customer-7");
        seen.EventName.Should().Be("tests.thing-happened.v1");
        seen.Position.Should().Be("things[2]@41");
    }

    private sealed class CapturingDispatcher(Action<IncomingMessage> capture) : IMessageDispatcher
    {
        public Task<DispatchOutcome> DispatchAsync(IncomingMessage message, string consumerName, CancellationToken cancellationToken)
        {
            capture(message);
            return Task.FromResult(DispatchOutcome.Handled);
        }
    }
}
