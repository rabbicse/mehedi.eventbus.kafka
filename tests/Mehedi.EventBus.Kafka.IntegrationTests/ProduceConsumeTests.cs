using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Mehedi.EventBus.Kafka.IntegrationTests;

[Trait("Category", "Integration")]
public sealed class ProduceConsumeTests(KafkaFixture kafka) : IAsyncDisposable
{
    private readonly CancellationToken _ct = TestContext.Current.CancellationToken;
    private readonly string _topic = KafkaFixture.NewTopic();
    private readonly string _group = $"g-{Guid.NewGuid():N}";
    private IHost? _host;

    private async Task<IHost> StartAsync(Action<EventBusBuilder>? configure = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<Inbox>();
        builder.Services.AddEventBus(bus =>
        {
            bus.AddKafka(o => o.BootstrapServers = kafka.BootstrapServers)
               .AddHandler<PaymentReceived, PaymentReceivedHandler>()
               .AddHandler<PaymentRefused, AlwaysFailingPaymentRefusedHandler>()
               .AddEvent<SomethingElse>()
               .AddKafkaConsumer(c =>
               {
                   c.GroupId = _group;
                   c.Topics = [_topic];
                   c.CreateMissingTopics = true;
                   c.MaxAttempts = 2;
                   c.InitialBackoff = TimeSpan.FromMilliseconds(50);
               });
            configure?.Invoke(bus);
        });

        _host = builder.Build();
        await _host.StartAsync(_ct);
        return _host;
    }

    [Fact]
    public async Task A_published_event_reaches_its_handler_with_key_and_headers()
    {
        var host = await StartAsync();
        var sent = new PaymentReceived("acct-1", 1);

        await host.Services.GetRequiredService<IEventPublisher>().PublishAsync(_topic, "acct-1", sent, _ct);

        var inbox = host.Services.GetRequiredService<Inbox>();
        await inbox.WaitForAsync(i => !i.Received.IsEmpty, _ct);
        var (received, context) = inbox.Received.Single();
        received.Should().Be(sent);
        context.EventName.Should().Be("it.payment-received.v1");
        context.ConsumerName.Should().Be(_group);
        context.Message.Key.Should().Be("acct-1");
        context.Message.Headers[EventHeaders.EventId].Should().Be(sent.EventId.ToString());
        context.Message.Headers.Should().ContainKey(EventHeaders.OccurredOn);
    }

    [Fact]
    public async Task Events_with_the_same_key_arrive_in_order()
    {
        var host = await StartAsync();
        var publisher = host.Services.GetRequiredService<IEventPublisher>();

        for (var sequence = 1; sequence <= 20; sequence++)
        {
            await publisher.PublishAsync(_topic, "acct-ordered", new PaymentReceived("acct-ordered", sequence), _ct);
        }

        var inbox = host.Services.GetRequiredService<Inbox>();
        await inbox.WaitForAsync(i => i.Received.Count == 20, _ct);
        inbox.Received.Select(r => r.Event.Sequence).Should().Equal(Enumerable.Range(1, 20));
    }

    [Fact]
    public async Task A_message_that_keeps_failing_is_dead_lettered_and_the_consumer_moves_on()
    {
        var host = await StartAsync();
        var publisher = host.Services.GetRequiredService<IEventPublisher>();
        var refused = new PaymentRefused("acct-2");

        await publisher.PublishAsync(_topic, "acct-2", refused, _ct);
        await publisher.PublishAsync(_topic, "acct-2", new PaymentReceived("acct-2", 1), _ct);

        var inbox = host.Services.GetRequiredService<Inbox>();
        await inbox.WaitForAsync(i => !i.Received.IsEmpty, _ct);
        inbox.RefusedAttempts.Should().Be(2);

        var dead = ReadOne($"{_topic}.dlq");
        dead.Message.Key.Should().Be("acct-2");
        Header(dead, EventHeaders.EventName).Should().Be("it.payment-refused.v1");
        Header(dead, EventHeaders.EventId).Should().Be(refused.EventId.ToString());
        Header(dead, KafkaHeaders.DeadLetterError).Should().Be("cannot handle refusals");
        Header(dead, KafkaHeaders.DeadLetterConsumer).Should().Be(_group);
    }

    [Fact]
    public async Task Events_this_service_does_not_handle_are_skipped()
    {
        var host = await StartAsync();
        var publisher = host.Services.GetRequiredService<IEventPublisher>();

        await publisher.PublishAsync(_topic, "x", new SomethingElse(), _ct);
        await publisher.PublishAsync(_topic, "x", new PaymentReceived("x", 1), _ct);

        await host.Services.GetRequiredService<Inbox>().WaitForAsync(i => i.Received.Count == 1, _ct);
    }

    [Fact]
    public async Task A_restarted_consumer_group_continues_after_the_last_handled_message()
    {
        var first = await StartAsync();
        await first.Services.GetRequiredService<IEventPublisher>().PublishAsync(_topic, "k", new PaymentReceived("k", 1), _ct);
        await first.Services.GetRequiredService<Inbox>().WaitForAsync(i => i.Received.Count == 1, _ct);
        await first.StopAsync(_ct);
        first.Dispose();

        var second = await StartAsync();
        await second.Services.GetRequiredService<IEventPublisher>().PublishAsync(_topic, "k", new PaymentReceived("k", 2), _ct);

        var inbox = second.Services.GetRequiredService<Inbox>();
        await inbox.WaitForAsync(i => i.Received.Count >= 1, _ct);
        await Task.Delay(1000, _ct);
        inbox.Received.Select(r => r.Event.Sequence).Should().Equal(2);
    }

    private ConsumeResult<string, byte[]> ReadOne(string topic)
    {
        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = kafka.BootstrapServers,
            GroupId = $"reader-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
        }).Build();
        consumer.Subscribe(topic);
        return consumer.Consume(TimeSpan.FromSeconds(30)) ?? throw new TimeoutException($"Nothing arrived on {topic}.");
    }

    private static string Header(ConsumeResult<string, byte[]> result, string key) =>
        Encoding.UTF8.GetString(result.Message.Headers.GetLastBytes(key));

    public async ValueTask DisposeAsync()
    {
        if (_host is not null)
        {
            await _host.StopAsync(CancellationToken.None);
            _host.Dispose();
        }
    }
}
