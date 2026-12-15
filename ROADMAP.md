# Roadmap

Planned work, roughly in priority order. Comments and pull requests are welcome; open an issue to discuss an item.

## Next (2.1)

- **DI and hosting extensions.** `services.AddKafkaEventBus(configuration)` plus typed handlers (`IIntegrationEventHandler<OrderCreated>`) and a built-in hosted consumer, so the sample's wiring becomes three lines.
- **Options pattern.** Bind producer and consumer settings from `IConfiguration`, and let users set any Confluent client property (SASL/SSL for Confluent Cloud, Aiven, Azure Event Hubs, MSK; compression; linger; batch size).
- **Production defaults.** Idempotent producer (`enable.idempotence=true`), no librdkafka debug logging by default, structured log messages.
- **Clean nullability.** Nullable events and no compiler warnings in the public API.

## Reliability (2.2)

- **At-least-once delivery.** Commit the offset only after the handler succeeds.
- **Retries and a dead-letter topic** for messages that keep failing, with the error in headers.
- **Graceful shutdown** that finishes the current message and closes the consumer (leaves the group cleanly).
- **Type allow-list.** Map short, stable event names to types instead of trusting the assembly-qualified name in a header. This also lets you rename or move an event class without breaking consumers.

## Observability

- OpenTelemetry tracing (W3C `traceparent` header propagated from producer to consumer) and metrics (published, consumed, failed, lag).
- Health check for the broker connection (`AddKafkaEventBusHealthCheck()`).

## Ecosystem

- Pluggable serializers (System.Text.Json source generation for AOT, Avro or Protobuf with Schema Registry).
- .NET Aspire integration sample.
- Benchmarks (BenchmarkDotNet) published with each release.
