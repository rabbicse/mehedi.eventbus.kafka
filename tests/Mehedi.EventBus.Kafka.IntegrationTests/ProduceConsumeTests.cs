using System.Text;
using Confluent.Kafka;

namespace Mehedi.EventBus.Kafka.IntegrationTests;

public class ProduceConsumeTests(KafkaFixture kafka)
{
    [Fact]
    public async Task Published_event_is_consumed_with_its_id_date_and_payload()
    {
        var topic = KafkaFixture.NewTopic();
        using var producer = kafka.CreateProducer(topic);
        await using var collector = await EventCollector.StartAsync(kafka.CreateConsumer(topic), topic);
        var sent = new OrderPlaced("ORD-42", 12.5m);

        var persisted = await producer.PublishAsync(sent, TestContext.Current.CancellationToken);

        persisted.Should().BeTrue();
        var received = (await collector.WaitForAsync(1)).Single();
        received.Should().BeOfType<OrderPlaced>().And.Be(sent);
    }

    [Fact]
    public async Task App_receives_events_it_published_itself()
    {
        // Regression test: 1.x dropped messages whose "sender" header matched the consumer's InstanceId.
        var topic = KafkaFixture.NewTopic();
        using var producer = kafka.CreateProducer(topic, instanceId: "same-app");
        await using var collector = await EventCollector.StartAsync(
            kafka.CreateConsumer(topic, instanceId: "same-app"), topic);
        var sent = new OrderPlaced("SELF-1", 1m);

        await producer.PublishAsync(sent, TestContext.Current.CancellationToken);

        (await collector.WaitForAsync(1)).Single().Id.Should().Be(sent.Id);
    }

    [Fact]
    public async Task Different_event_types_on_one_topic_are_dispatched_to_their_own_types()
    {
        var topic = KafkaFixture.NewTopic();
        using var producer = kafka.CreateProducer(topic);
        await using var collector = await EventCollector.StartAsync(kafka.CreateConsumer(topic), topic);
        var order = new OrderPlaced("ORD-7", 70m);
        var payment = new PaymentCaptured(order.Id, "EUR", ["card", "3ds"]);

        await producer.PublishAsync(order, TestContext.Current.CancellationToken);
        await producer.PublishAsync(payment, TestContext.Current.CancellationToken);

        var received = await collector.WaitForAsync(2);
        received.OfType<OrderPlaced>().Single().Should().Be(order);
        var receivedPayment = received.OfType<PaymentCaptured>().Single();
        receivedPayment.OrderId.Should().Be(order.Id);
        receivedPayment.Tags.Should().Equal("card", "3ds");
    }

    [Fact]
    public async Task Each_consumer_group_gets_its_own_copy()
    {
        var topic = KafkaFixture.NewTopic();
        using var producer = kafka.CreateProducer(topic);
        await using var billing = await EventCollector.StartAsync(kafka.CreateConsumer(topic, "billing"), topic);
        await using var shipping = await EventCollector.StartAsync(kafka.CreateConsumer(topic, "shipping"), topic);
        var sent = new OrderPlaced("FAN-1", 5m);

        await producer.PublishAsync(sent, TestContext.Current.CancellationToken);

        (await billing.WaitForAsync(1)).Single().Id.Should().Be(sent.Id);
        (await shipping.WaitForAsync(1)).Single().Id.Should().Be(sent.Id);
    }

    [Fact]
    public async Task Many_events_all_arrive_once()
    {
        const int count = 200;
        var topic = KafkaFixture.NewTopic();
        using var producer = kafka.CreateProducer(topic);
        await using var collector = await EventCollector.StartAsync(kafka.CreateConsumer(topic), topic);
        var sent = Enumerable.Range(0, count).Select(i => new OrderPlaced($"BULK-{i}", i)).ToList();

        await Task.WhenAll(sent.Select(e => producer.PublishAsync(e, TestContext.Current.CancellationToken)));

        var received = await collector.WaitForAsync(count);
        received.Select(e => e.Id).Should().BeEquivalentTo(sent.Select(e => e.Id));
    }

    [Fact]
    public async Task Message_follows_the_documented_wire_format()
    {
        // Other apps (or other languages) depend on this contract: key, JSON value and headers.
        var topic = KafkaFixture.NewTopic();
        using var producer = kafka.CreateProducer(topic, instanceId: "wire-test");
        var sent = new OrderPlaced("WIRE-1", 3.25m);
        await producer.PublishAsync(sent, TestContext.Current.CancellationToken);

        using var raw = new ConsumerBuilder<byte[], string>(new ConsumerConfig
        {
            BootstrapServers = kafka.BootstrapServers,
            GroupId = $"raw-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest
        }).Build();
        raw.Subscribe(topic);
        var message = raw.Consume(TimeSpan.FromSeconds(30))?.Message;
        raw.Close();

        message.Should().NotBeNull();
        message!.Key.Should().Equal(sent.Id.ToByteArray());
        message.Value.Should().Contain("\"orderNumber\":\"WIRE-1\"").And.Contain("\"amount\":3.25");
        Header(message, "id").Should().Be(sent.Id.ToString());
        Header(message, "sender").Should().Be("wire-test");
        Header(message, "type").Should().Be(typeof(OrderPlaced).AssemblyQualifiedName);
    }

    [Fact]
    public async Task Unknown_event_type_raises_ExceptionThrown_and_the_consumer_keeps_going()
    {
        var topic = KafkaFixture.NewTopic();
        await using var collector = await EventCollector.StartAsync(kafka.CreateConsumer(topic), topic);

        using (var raw = new ProducerBuilder<byte[], string>(new ProducerConfig { BootstrapServers = kafka.BootstrapServers }).Build())
        {
            await raw.ProduceAsync(topic, new Message<byte[], string>
            {
                Key = Guid.NewGuid().ToByteArray(),
                Value = "{}",
                Headers = new Headers { { "type", Encoding.UTF8.GetBytes("No.Such.Type, NoSuchAssembly") } }
            }, TestContext.Current.CancellationToken);
        }

        using var producer = kafka.CreateProducer(topic);
        var good = new OrderPlaced("AFTER-BAD", 1m);
        await producer.PublishAsync(good, TestContext.Current.CancellationToken);

        (await collector.WaitForAsync(1)).Single().Id.Should().Be(good.Id);
        collector.Errors.Should().Contain(e => e.Message.Contains("No.Such.Type"));
    }

    [Fact]
    public async Task Cancelling_stops_the_consumer_and_raises_ConsumerStopped()
    {
        var topic = KafkaFixture.NewTopic();
        var collector = await EventCollector.StartAsync(kafka.CreateConsumer(topic), topic);
        await Task.Delay(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);

        await collector.StopAsync();

        collector.Stopped.Should().BeTrue();
        await collector.DisposeAsync();
    }

    private static string Header(Message<byte[], string> message, string key) =>
        Encoding.UTF8.GetString(message.Headers.GetLastBytes(key));
}
