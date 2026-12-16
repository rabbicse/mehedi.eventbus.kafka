# Mehedi.EventBus.Kafka

[![NuGet](https://img.shields.io/nuget/v/Mehedi.EventBus.Kafka?logo=nuget)](https://www.nuget.org/packages/Mehedi.EventBus.Kafka/)
[![Downloads](https://img.shields.io/nuget/dt/Mehedi.EventBus.Kafka)](https://www.nuget.org/packages/Mehedi.EventBus.Kafka/)
[![Build and Test](https://github.com/rabbicse/mehedi.eventbus.kafka/actions/workflows/build.yml/badge.svg)](https://github.com/rabbicse/mehedi.eventbus.kafka/actions/workflows/build.yml)
[![k6](https://github.com/rabbicse/mehedi.eventbus.kafka/actions/workflows/k6.yml/badge.svg)](https://github.com/rabbicse/mehedi.eventbus.kafka/actions/workflows/k6.yml)
![.NET 8 | 10](https://img.shields.io/badge/.NET-8%20%7C%2010-512BD4?logo=dotnet)
[![License: GPL v3](https://img.shields.io/badge/license-GPLv3-blue)](LICENSE)

A small, dependable **Apache Kafka event bus for .NET 8 and .NET 10**. Publish an `IntegrationEvent` from one service and handle it as a strongly typed C# object in another, with ordering per key, retries, dead letters and tracing. You don't write serializers, topic plumbing or type mapping.

```csharp
builder.Services.AddEventBus(bus => bus
    .AddKafka(builder.Configuration.GetSection("Kafka"))
    .AddHandler<OrderCreated, ReserveStockHandler>()
    .AddKafkaConsumer(c => { c.GroupId = "inventory"; c.Topics = ["orders"]; }));

await publisher.PublishAsync("orders", order.CustomerId, new OrderCreated(order.CustomerId, 99.90m));   // service A

public sealed class ReserveStockHandler : IIntegrationEventHandler<OrderCreated>                       // service B
{
    public Task HandleAsync(OrderCreated e, ConsumeContext context, CancellationToken ct) => /* ... */;
}
```

## Why use it

- **Typed events end to end, named on the wire.** Events are C# records with an `[EventName("orders.order-created.v1")]`.
  The name, not a .NET type name, travels in a header, so any service (or language) that knows the name can read it.
- **Several event types on one topic.** Each message carries its event name, and each arrives at its own typed handlers.
- **Ordered per key.** You pass a string partition key (for example a customer id); Kafka keeps one key's events in order.
- **At least once, never silently lost.** Idempotent producer with `acks=all`. Offsets are stored only after the
  handlers succeed. A failing message is retried in place with backoff, then moved to a dead-letter topic.
- **Designed for a transactional outbox and inbox.** [Mehedi.EventBus.Outbox](https://github.com/rabbicse/mehedi.eventbus.outbox)
  (in development, not on NuGet yet) publishes through this transport and deduplicates on the consumer side.
- **Traced.** W3C `traceparent` / `tracestate` headers and activities on the `Mehedi.EventBus` source.
- **Built on [Confluent.Kafka](https://github.com/confluentinc/confluent-kafka-dotnet)**, the official .NET client (librdkafka).
- **Tested against a real broker.** Unit, integration (Testcontainers), functional (ASP.NET Core) and k6 load tests.

## Contents

- [Install](#install)
- [Getting started](#getting-started)
- [Run the sample](#run-the-sample)
- [Configuration](#configuration)
- [Failures, retries and dead letters](#failures-retries-and-dead-letters)
- [How messages look on the wire](#how-messages-look-on-the-wire)
- [Testing](#testing)
- [Performance](#performance)
- [Upgrading from 2.x](#upgrading-from-2x)
- [FAQ](#faq)

## Install

```bash
dotnet add package Mehedi.EventBus.Kafka
```

Supports **.NET 8 and .NET 10** (both LTS) from 3.2.0. The old 1.x API (`1.0.12`) is kept on the [`net8`](https://github.com/rabbicse/mehedi.eventbus.kafka/tree/net8) branch for existing code only.

You also need a Kafka broker. For local development, one command starts one:

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:4.3.1
```

## Getting started

### 1. Define an event

```csharp
using Mehedi.EventBus;

[EventName("orders.order-created.v1")]
public sealed record OrderCreated(string CustomerId, decimal Amount) : IntegrationEvent;
```

`IntegrationEvent` adds `EventId` (a time-ordered UUID v7) and `OccurredOnUtc`. Put shared events in a small contracts library, or
let each service declare its own record with the same name and properties.

### 2. Register the bus

```csharp
builder.Services.AddEventBus(bus => bus
    .AddKafka(builder.Configuration.GetSection("Kafka"))      // producer: IEventPublisher
    .AddHandler<OrderCreated, OrderCreatedHandler>()          // what this service consumes
    .AddKafkaConsumer(consumer =>                             // a hosted consumer group
    {
        consumer.GroupId = "billing";
        consumer.Topics = ["orders"];
    }));
```

```json
{ "Kafka": { "BootstrapServers": "localhost:9092", "ClientId": "billing" } }
```

A publish-only service skips `AddHandler` and `AddKafkaConsumer`. A consume-only service still calls `AddKafka` (it
holds the connection settings) and never resolves `IEventPublisher`.

### 3. Publish

```csharp
app.MapPost("/orders", async (CreateOrder request, IEventPublisher publisher, CancellationToken ct) =>
{
    var @event = new OrderCreated(request.CustomerId, request.Amount);
    await publisher.PublishAsync("orders", request.CustomerId, @event, ct);   // topic, partition key, event
    return Results.Accepted($"/orders/{@event.EventId}");
});
```

`PublishAsync` returns when Kafka has stored the message on all in-sync replicas, and throws `EventBusException` if it
could not. To publish only when your database transaction commits, use the outbox instead of calling it directly.

### 4. Handle

```csharp
public sealed class OrderCreatedHandler(ILogger<OrderCreatedHandler> logger) : IIntegrationEventHandler<OrderCreated>
{
    public Task HandleAsync(OrderCreated order, ConsumeContext context, CancellationToken ct)
    {
        logger.LogInformation("Order {Id} for {Customer}", order.EventId, order.CustomerId);
        return Task.CompletedTask;
    }
}
```

Handlers are resolved from a new DI scope per message, so they can take a `DbContext`. Every consumer group gets its
own copy of each event; consumers in the same group share the topic's partitions. Delivery is at least once, so make
handlers idempotent or add the inbox (`bus.AddInbox<TDbContext>()` from Mehedi.EventBus.Outbox).

A runnable Minimal API that does all of this is in [`samples/Mehedi.EventBus.Kafka.Sample.Api`](samples/Mehedi.EventBus.Kafka.Sample.Api).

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

`KafkaOptions` (`AddKafka(section)` or `AddKafka(o => ...)`), validated at startup:

| Option | Default | |
|---|---|---|
| `BootstrapServers` | (required) | For example `broker1:9092,broker2:9092`. |
| `ClientId` | | Names the app in broker logs and metrics. |
| `Settings` | | Any other librdkafka setting for producer and consumers, such as `security.protocol`, `sasl.mechanisms`. |
| `DeliveryTimeout` | 30 s | How long the producer keeps trying one message. |

`KafkaConsumerOptions` (`AddKafkaConsumer(c => ...)`, call it once per consumer group):

| Option | Default | |
|---|---|---|
| `GroupId` | (required) | Consumer group. It is also the consumer name the inbox records events under. |
| `Topics` | (required) | Topics to read. |
| `MaxAttempts` | 5 | Attempts per message before it is dead-lettered (1 = no retry). |
| `InitialBackoff` / `MaxBackoff` | 1 s / 30 s | Retry backoff, doubling each attempt. |
| `DeadLetterTopic` | `{topic}.dlq` | Where a message goes after its last attempt. `null` stops the consumer instead. |
| `AutoOffsetReset` | `Earliest` | Where a new group starts. |
| `CreateMissingTopics` | `false` | Create the topics and dead-letter topics at startup (handy in development). |
| `TopicPartitions` / `TopicReplicationFactor` | 3 / 1 | For topics it creates. |

Fixed client settings: producer `enable.idempotence=true`, `acks=all`; consumer `enable.auto.offset.store=false`
(offsets are stored only after a message is done).

## Failures, retries and dead letters

| Situation | What happens |
|---|---|
| A handler throws | Retried in place with backoff, up to `MaxAttempts`. Later messages of that partition wait, so per-key order is kept. |
| Still failing | Copied to the dead-letter topic with `dlq-error`, `dlq-error-type`, `dlq-source-topic`, `dlq-source-position`, `dlq-consumer` and `dlq-attempts` headers, then skipped. |
| No dead-letter topic (`null`) | The consumer stops with an error; the message is retried after a restart. |
| Unknown event name, or no handler | Skipped and committed. |
| Shutdown mid-message | The offset is not stored, so the message is delivered again. |

## How messages look on the wire

Useful when a service in another language reads or writes the same topic:

| Part | Content |
|---|---|
| Key | The partition key you passed, UTF-8 |
| Value | The event as UTF-8 JSON, camelCase (`{"customerId":"c-1","amount":42.5,"eventId":"...","occurredOnUtc":"..."}`) |
| Header `event-name` | The `[EventName]`, for example `orders.order-created.v1` |
| Header `event-id` | The event id |
| Header `occurred-on` | ISO 8601 UTC timestamp |
| Headers `traceparent`, `tracestate` | W3C trace context, when there is a current activity |

## Testing

```bash
dotnet test                                   # all tests; integration and functional tests need Docker
dotnet test --project tests/Mehedi.EventBus.Kafka.UnitTests
```

| Suite | What it covers |
|---|---|
| `tests/Mehedi.EventBus.Kafka.UnitTests` | Headers, registration and options validation, consumer retry and dead-letter logic |
| `tests/Mehedi.EventBus.Kafka.IntegrationTests` | Real broker (Testcontainers): round trip, per-key ordering, dead letters, unknown events, restart without loss |
| `tests/Mehedi.EventBus.Kafka.FunctionalTests` | The sample API in memory (`WebApplicationFactory`) against a real broker: HTTP in, Kafka through, HTTP out |
| `tests/k6/smoke.js` | One user, five orders: API up, publish works, the app consumes its event |
| `tests/k6/load.js` | Ramps to 50 users (`PEAK_VUS`), checks latency and error thresholds, and fails if any event is lost |

```bash
docker compose -f samples/docker-compose.yml up -d --build
k6 run tests/k6/smoke.js
k6 run -e PEAK_VUS=100 tests/k6/load.js
```

## Performance

One run of `tests/k6/load.js` against 2.x on a developer laptop. Kafka 4.3.1 single node and the sample API both ran
in Docker Desktop, 50 virtual users for about 1 m 45 s:

| Metric | Result |
|---|---|
| Events published (HTTP 202) | 28 690 |
| Events consumed | 28 690 (no loss) |
| Failed requests | 0 % |
| `POST /orders` p95 / p99 | 84 ms / 188 ms |
| Throughput | ~273 requests/s |

Each request waits for `acks=all` before it returns, so this measures durable publishes, not fire-and-forget. Your
numbers depend on hardware and broker setup. Run the script against your own environment.

## Upgrading from 3.0 to 3.1

No code changes. 3.1 depends on Mehedi.EventBus.Abstractions 3.1, whose new events get time-ordered UUID v7 ids, which
index better as database keys. The wire format is unchanged, so 3.0 and 3.1 services read each other's messages.

## Upgrading from 2.x

3.0 is a breaking release, built on Mehedi.EventBus.Abstractions 3.0.

| 2.x | 3.0 |
|---|---|
| `new KafkaEventProducer(new KafkaProducerConfig(...))` | `AddEventBus(bus => bus.AddKafka(...))`, inject `IEventPublisher` |
| `PublishAsync(event)` returns `bool` | `PublishAsync(topic, key, event)`; throws `EventBusException` on failure |
| `KafkaEventConsumer` + `EventReceived` + your own `BackgroundService` | `AddHandler<TEvent, THandler>()` + `AddKafkaConsumer(...)` |
| Key: `Guid` bytes; headers `id`, `type` (.NET type name), `sender` | Key: your string; headers `event-name`, `event-id`, `occurred-on`, `traceparent` |
| `Id`, `CreationDate` | `EventId`, `OccurredOnUtc`, plus `[EventName]` |
| Auto commit; a failing handler's message was lost | Commit after handling; retries and a dead-letter topic |

2.x and 3.0 cannot read each other's messages. Drain a topic, or use a new one, when you switch.

## FAQ

**Does it support .NET 8?** Yes, from 3.2.0 the package targets .NET 8 and .NET 10. On .NET 8 it depends on the 8.0 `Microsoft.Extensions.*` packages, so it doesn't force your app onto newer ones. 2.x targeted .NET 10 only, and 1.0.12 (the `net8` branch) has the old 1.x API.

**Where do `IntegrationEvent`, `IEventPublisher` and `IIntegrationEventHandler<T>` come from?** From
[Mehedi.EventBus.Abstractions](https://www.nuget.org/packages/Mehedi.EventBus.Abstractions), installed automatically.
Depend on those in your application code and keep Kafka at the edges.

**Can several services publish to one topic?** Yes. Each consumer group gets every event, and the `event-name` header
tells it which handlers to run.

**Can an app consume the events it publishes?** Yes.

**How do I run tests without Kafka?** Register `bus.AddInMemory()` from
[Mehedi.EventBus.InMemory](https://www.nuget.org/packages/Mehedi.EventBus.InMemory) instead of `AddKafka(...)` and
`AddKafkaConsumer(...)`. Your publishers and handlers stay the same, and messages go through the same dispatcher,
filters and headers in process.

## Roadmap and contributing

See [ROADMAP.md](ROADMAP.md) for planned work and [CONTRIBUTING.md](CONTRIBUTING.md) to get involved. Changes are listed in [CHANGELOG.md](CHANGELOG.md).

If this library saves you time, please ⭐ star the repository. It helps other .NET developers find it.

## Credits

The design is adapted from [eShop](https://github.com/dotnet/eShop/tree/main/src/EventBus) and [SuperSafeBank](https://github.com/mizrael/SuperSafeBank).

## License

[GPL-3.0](LICENSE)
