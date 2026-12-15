# Roadmap

Planned work, roughly in priority order. Comments and pull requests are welcome; open an issue to discuss an item.

## Next (2.1)

- **Options pattern.** Bind producer and consumer settings from `IConfiguration`, and let users set any Confluent client property (SASL/SSL for Confluent Cloud, Aiven, Azure Event Hubs, MSK; compression; linger; batch size).
- **Clean nullability.** Nullable events and no compiler warnings in the public API.

## Reliability (2.2)

- **Remove legacy type resolution.** Require stable event names and remove the assembly-qualified type-header fallback, so consumers never need to load producer event types.

## Observability

- OpenTelemetry tracing (W3C `traceparent` header propagated from producer to consumer) and metrics (published, consumed, failed, lag).
- Health check for the broker connection (`AddKafkaEventBusHealthCheck()`).

## Ecosystem

- Pluggable serializers (System.Text.Json source generation for AOT, Avro or Protobuf with Schema Registry).
- .NET Aspire integration sample.
- Benchmarks (BenchmarkDotNet) published with each release.
