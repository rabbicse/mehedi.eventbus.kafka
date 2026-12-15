# Mehedi.EventBus.Kafka

[![NuGet](https://img.shields.io/nuget/v/Mehedi.EventBus.Kafka?logo=nuget)](https://www.nuget.org/packages/Mehedi.EventBus.Kafka/)
[![Downloads](https://img.shields.io/nuget/dt/Mehedi.EventBus.Kafka)](https://www.nuget.org/packages/Mehedi.EventBus.Kafka/)
[![Build and Test](https://github.com/rabbicse/mehedi.eventbus.kafka/actions/workflows/build.yml/badge.svg)](https://github.com/rabbicse/mehedi.eventbus.kafka/actions/workflows/build.yml)
[![k6](https://github.com/rabbicse/mehedi.eventbus.kafka/actions/workflows/k6.yml/badge.svg)](https://github.com/rabbicse/mehedi.eventbus.kafka/actions/workflows/k6.yml)
![.NET 10](https://img.shields.io/badge/.NET-10-512BD4?logo=dotnet)
[![License: GPL v3](https://img.shields.io/badge/license-GPLv3-blue)](LICENSE)

A small, dependable **Apache Kafka event bus for .NET 10**. Publish an `IntegrationEvent` from one service, receive it as the same strongly typed C# object in another. You don't write serializers, topic plumbing or type mapping.

```csharp
await producer.PublishAsync(new OrderCreated("c-42", 99.90m));   // service A

consumer.EventReceived += (_, e) => e switch                       // service B
{
    OrderCreated o => HandleAsync(o),
    _ => Task.CompletedTask
};
```

## Why use it

- **Typed events end to end.** Events are plain C# records. The consumer gets back the exact type that was published, not a JSON string.
- **Several event types on one topic.** Each message carries its .NET type in a header, so one topic can carry `OrderCreated`, `PaymentCaptured` and more, and each arrives as its own type.
- **Safe defaults.** Producer `acks=all`; consumer groups with automatic offset commit; topics are created on first use.
- **Small surface.** Two classes (`KafkaEventProducer`, `KafkaEventConsumer`) behind two interfaces (`IEventProducer`, `IEventConsumer`). You can swap the transport in tests.
- **Built on [Confluent.Kafka](https://github.com/confluentinc/confluent-kafka-dotnet)**, the official .NET client (librdkafka).
- **Tested against a real broker.** Unit, integration (Testcontainers), functional (ASP.NET Core) and k6 load tests run in CI.

## Contents

- [Install](#install)
- [Getting started](#getting-started)
- [ASP.NET Core (.NET 10) example](#aspnet-core-net-10-example)
- [Run the sample](#run-the-sample)
- [Configuration](#configuration)
- [How messages look on the wire](#how-messages-look-on-the-wire)
- [Testing](#testing)
- [Performance](#performance)
- [FAQ](#faq)
- [Roadmap and contributing](#roadmap-and-contributing)

## Install

```bash
dotnet add package Mehedi.EventBus.Kafka
```

Requires **.NET 10**. For .NET 8, use the 1.x line (`1.0.12`), kept on the [`net8`](https://github.com/rabbicse/mehedi.eventbus.kafka/tree/net8) branch.

You also need a Kafka broker. For local development, one command starts one:

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:4.3.1
```

## Getting started

### 1. Define an event

Inherit from `IntegrationEvent`. It gives every event an `Id` (a `Guid`, also used as the Kafka message key) and a `CreationDate` (UTC).

```csharp
using Mehedi.EventBus;

public sealed record OrderCreated(string CustomerId, decimal Amount) : IntegrationEvent;
```

> Put shared events in a small contracts library that both the publisher and the consumer reference. The consumer finds the type by its assembly-qualified name.

### 2. Publish

```csharp
using Mehedi.EventBus.Kafka;
using Microsoft.Extensions.Logging.Abstractions;

using var producer = new KafkaEventProducer(
    new KafkaProducerConfig("localhost:9092", topicBaseName: "orders", instanceId: "order-service"),
    NullLogger<KafkaEventProducer>.Instance);

bool persisted = await producer.PublishAsync(new OrderCreated("c-42", 99.90m));
```

`PublishAsync` returns `true` when Kafka has stored the message on all in-sync replicas.

### 3. Consume

```csharp
using var consumer = new KafkaEventConsumer(
    new KafkaConsumerConfig("localhost:9092", topicName: "orders", consumerGroup: "billing", instanceId: "billing-1"),
    NullLogger<KafkaEventConsumer>.Instance);

consumer.EventReceived += (_, @event) =>
{
    if (@event is OrderCreated order)
        Console.WriteLine($"Order {order.Id}: {order.CustomerId} paid {order.Amount}");
    return Task.CompletedTask;
};
consumer.ExceptionThrown += (_, ex) => Console.Error.WriteLine(ex);

await consumer.Subscribe("orders");
await consumer.StartConsumeAsync(cancellationToken);   // runs until the token is cancelled
```

Every consumer group gets its own copy of each event. Consumers in the same group share the topic's partitions.

## ASP.NET Core (.NET 10) example

A Minimal API that publishes on `POST /orders` and consumes in a hosted service. The full, runnable version is in [`samples/Mehedi.EventBus.Kafka.Sample.Api`](samples/Mehedi.EventBus.Kafka.Sample.Api).

**appsettings.json**

```json
{
  "Kafka": {
    "BootstrapServers": "localhost:9092",
    "Topic": "orders",
    "ConsumerGroup": "order-api"
  }
}
```

**Program.cs**

```csharp
using Mehedi.EventBus;
using Mehedi.EventBus.Kafka;
using Microsoft.Extensions.Options;

var builder = WebApplication.CreateBuilder(args);
builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection("Kafka"));

// Producer: one shared, thread-safe instance.
builder.Services.AddSingleton(sp =>
{
    var o = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
    return new KafkaProducerConfig(o.BootstrapServers, o.Topic, Environment.MachineName);
});
builder.Services.AddSingleton<IEventProducer, KafkaEventProducer>();

// Consumer: started and stopped with the app.
builder.Services.AddSingleton(sp =>
{
    var o = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
    return new KafkaConsumerConfig(o.BootstrapServers, o.Topic, o.ConsumerGroup, Environment.MachineName);
});
builder.Services.AddSingleton<KafkaEventConsumer>();
builder.Services.AddHostedService<OrderEventsConsumer>();

var app = builder.Build();

app.MapPost("/orders", async (CreateOrder request, IEventProducer producer, CancellationToken ct) =>
{
    var @event = new OrderCreated(request.CustomerId, request.Amount);
    return await producer.PublishAsync(@event, ct)
        ? Results.Accepted($"/orders/{@event.Id}", new { id = @event.Id })
        : Results.Problem("Kafka did not persist the event.", statusCode: 503);
});

app.Run();

public sealed record CreateOrder(string CustomerId, decimal Amount);

public sealed class KafkaOptions
{
    public string BootstrapServers { get; set; } = "localhost:9092";
    public string Topic { get; set; } = "orders";
    public string ConsumerGroup { get; set; } = "order-api";
}
```

**OrderEventsConsumer.cs**

```csharp
public sealed class OrderEventsConsumer(
    KafkaEventConsumer consumer,
    IOptions<KafkaOptions> options,
    ILogger<OrderEventsConsumer> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        consumer.EventReceived += (_, @event) =>
        {
            if (@event is OrderCreated order)
                logger.LogInformation("Order {Id} for {Customer}", order.Id, order.CustomerId);
            return Task.CompletedTask;
        };
        consumer.ExceptionThrown += (_, ex) => logger.LogError(ex, "Kafka consumer error");

        await consumer.Subscribe(options.Value.Topic);
        await consumer.StartConsumeAsync(stoppingToken);
    }
}
```

An app may consume the events it publishes itself (for example, to run background work). Since 2.0.6, the consumer never skips a message because of its sender.

## Hosted consumers

For typed handlers with retries and dead-lettering, register the hosted consumer:

```csharp
builder.Services
    .AddKafkaConsumer(options =>
    {
        options.BootstrapServers = "localhost:9092";
        options.GroupId = "ordering";
        options.Topics.Add("orders");
        options.MaxRetryAttempts = 3;
        options.DeadLetterTopicSuffix = ".dlq";
    })
    .AddHandler<OrderCreated, OrderCreatedHandler>();
```

Handlers run in a new DI scope, one message at a time per partition. Successful messages are committed after handling; failed messages are retried and then sent to the dead-letter topic. Unknown event names are ignored, and the `sender` header is tracing-only.

## Run the sample

The sample API and a single-node Kafka (KRaft) run with Docker Compose:

```bash
docker compose -f samples/docker-compose.yml up -d --build

curl -X POST http://127.0.0.1:8080/orders -H "Content-Type: application/json" \
     -d '{"customerId":"c-1","amount":42.5}'
# {"id":"3f0c..."}

curl http://127.0.0.1:8080/orders/3f0c...     # the event, once the app has consumed it
curl http://127.0.0.1:8080/stats              # {"published":1,"received":1}
```

If port 8080 is taken, set another one: `API_PORT=18080 docker compose -f samples/docker-compose.yml up -d --build`.

## Configuration

| `KafkaProducerConfig` | Meaning |
|---|---|
| `kafkaConnectionString` | Bootstrap servers, for example `broker1:9092,broker2:9092`. |
| `topicBaseName` | Topic that `PublishAsync` writes to. |
| `instanceId` | Written to the `sender` header for tracing. |
| `MessageTimeoutMs` | How long to keep retrying a send. Default 30 000. |
| `SocketTimeoutMs` | Network request timeout. Default 300 000. |

| `KafkaConsumerConfig` | Meaning |
|---|---|
| `kafkaConnectionString` | Bootstrap servers. |
| `topicName` | Topic to read. |
| `consumerGroup` | Consumer group id. Each group receives every event once. |
| `instanceId` | Identifies this instance. |

Fixed client settings: producer `acks=all`; consumer `auto.offset.reset=earliest`, `enable.auto.commit=true`, `allow.auto.create.topics=true`. All constructor arguments are required and validated.

## How messages look on the wire

Useful when a service in another language reads or writes the same topic:

| Part | Content |
|---|---|
| Key | `IntegrationEvent.Id` as 16 raw bytes (`Guid.ToByteArray()`) |
| Value | The event as UTF-8 JSON, camelCase property names (`{"customerId":"c-1","amount":42.5,"id":"...","creationDate":"..."}`). Reading is case-insensitive. |
| Header `id` | The event id as text |
| Header `type` | The .NET assembly-qualified type name, used by the consumer to pick the type |
| Header `sender` | The producer's `instanceId` (tracing only) |

An integration test checks this format, so it does not change silently.

## Testing

```bash
dotnet test                                   # all tests; integration and functional tests need Docker
dotnet test --project tests/Mehedi.EventBus.Kafka.UnitTests
```

| Suite | What it covers |
|---|---|
| `tests/Mehedi.EventBus.Kafka.Tests` | Typed dispatch, handler registration, event-name resolution, JSON serialization |
| `tests/Mehedi.EventBus.Kafka.UnitTests` | Config validation, key serialization, JSON options, argument checks |
| `tests/Mehedi.EventBus.Kafka.IntegrationTests` | Real broker (Testcontainers): round trip, self-consume, several event types, fan-out across groups, 200-event bulk, wire format, poison message, shutdown |
| `tests/Mehedi.EventBus.Kafka.FunctionalTests` | The sample API in memory (`WebApplicationFactory`) against a real broker: HTTP in, Kafka through, HTTP out |
| `tests/k6/smoke.js` | One user, five orders: API up, publish works, the app consumes its event |
| `tests/k6/load.js` | Ramps to 50 users (`PEAK_VUS`), checks latency and error thresholds, and fails if any event is lost |

```bash
docker compose -f samples/docker-compose.yml up -d --build
k6 run tests/k6/smoke.js
k6 run -e PEAK_VUS=100 tests/k6/load.js
```

## Performance

One run of `tests/k6/load.js` on a developer laptop. Kafka 4.3.1 single node and the sample API both ran in Docker Desktop, 50 virtual users for about 1 m 45 s:

| Metric | Result |
|---|---|
| Events published (HTTP 202) | 28 690 |
| Events consumed | 28 690 (no loss) |
| Failed requests | 0 % |
| `POST /orders` p95 / p99 | 84 ms / 188 ms |
| Throughput | ~273 requests/s |

Each request waits for `acks=all` before it returns, so this measures durable publishes, not fire-and-forget. Your numbers depend on hardware and broker setup. Run the script against your own environment.

## FAQ

**Does it support .NET 8?** Use version 1.0.12 (the `net8` branch). From 2.0.0 the package targets .NET 10.

**Where do `IntegrationEvent`, `IEventProducer` and `IEventConsumer` come from?** From [Mehedi.EventBus.Abstractions](https://www.nuget.org/packages/Mehedi.EventBus.Abstractions), installed automatically. Depend on the interfaces in your application code and keep Kafka at the edges.

**What happens when a handler throws, or a message cannot be read?** The legacy `KafkaEventConsumer` raises `ExceptionThrown` and moves on to the next message. Its offsets are committed automatically. For retries and dead-lettering, use the hosted consumer above.

**Can several services publish to one topic?** Yes. Each consumer group gets every event, and the `type` header tells the consumer which class to create.

## Roadmap and contributing

See [ROADMAP.md](ROADMAP.md) for planned work (including OpenTelemetry) and [CONTRIBUTING.md](CONTRIBUTING.md) to get involved. Changes are listed in [CHANGELOG.md](CHANGELOG.md).

If this library saves you time, please ⭐ star the repository. It helps other .NET developers find it.

## Credits

The design is adapted from [eShop](https://github.com/dotnet/eShop/tree/main/src/EventBus) and [SuperSafeBank](https://github.com/mizrael/SuperSafeBank).

## License

[GPL-3.0](LICENSE)
