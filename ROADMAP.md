# Roadmap

Planned work, roughly in priority order. Comments and pull requests are welcome; open an issue to discuss an item.

Done in 3.0: DI and hosting extensions with typed handlers, the options pattern (any librdkafka setting), an idempotent
producer, at-least-once delivery (offsets stored after handling), in-place retries with a dead-letter topic, graceful
shutdown, stable event names instead of .NET type names, and W3C trace propagation. A transactional outbox and inbox
ship separately as [Mehedi.EventBus.Outbox](https://github.com/rabbicse/mehedi.eventbus.outbox).

## Observability

- Metrics: consumed, failed, dead-lettered, consumer lag.
- Health check for the broker connection.

## Ecosystem

- Pluggable serializers (System.Text.Json source generation for AOT, Avro or Protobuf with Schema Registry).
- A dead-letter replay tool.
- .NET Aspire integration sample.
- Benchmarks (BenchmarkDotNet) published with each release.
