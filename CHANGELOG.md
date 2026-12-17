# Changelog

All notable changes to this package. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
CI publishes the csproj version when it is new, and otherwise raises the patch number. It publishes only when `src/`, `Directory.Packages.props`, `README.md` or `LICENSE` changed since the last release tag, so a version can contain only a README change.

## [3.2.0] - 2026-12-16

### Added
- Targets .NET 8 as well as .NET 10 (both LTS). On .NET 8 the package depends on the 8.0 `Microsoft.Extensions.*`
  packages, so it doesn't force a .NET 8 app onto newer ones.
- Depends on Mehedi.EventBus.Abstractions 3.2.0, which adds the same .NET 8 target. Unit and integration tests run on
  both runtimes.

## [3.1.0] - 2026-12-16

### Changed
- Depends on Mehedi.EventBus.Abstractions 3.1.0: new events get time-ordered UUID v7 ids. No code changes, and the wire
  format is unchanged, so 3.0 and 3.1 services read each other's messages.

### Fixed
- Publishing: pull-request builds no longer publish a package. The publish workflow ran after every successful
  "Build and Test", including pull-request builds, and packed `master` as it was then (3.0.2 was published that way,
  before #4 merged). It now runs only after a successful build of a push to `master`, or by hand.
- Publishing: a new major or minor version in the csproj is published as is (3.1.0), instead of being raised to the
  next patch first. A version that is already on nuget.org still gets the next patch. Releases are tagged `v<version>`.

## [3.0.3] - 2026-12-16

### Fixed
- Depends on Mehedi.EventBus.Abstractions 3.0.1. The 3.0 merge referenced 3.0.0, which was never published, so restore failed and 3.0 was not released.
- Tests: a handler that runs past `max.poll.interval.ms` doesn't stop the consumer, and a message being handled at
  shutdown is delivered again after restart.

### Changed (breaking: 3.0)
- Built on Mehedi.EventBus.Abstractions 3.0. Register with `services.AddEventBus(bus => bus.AddKafka(...).AddHandler<TEvent, THandler>().AddKafkaConsumer(...))`
  and publish with `IEventPublisher.PublishAsync(topic, key, event)`, which throws `EventBusException` on failure instead of returning `false`.
- Keys are strings you choose (the partition key), not the event id as `Guid` bytes.
- Headers are `event-name`, `event-id`, `occurred-on`, `traceparent` and `tracestate`. Events are found by their `[EventName]`, not by .NET type name. 2.x and 3.0 cannot read each other's messages.
- Removed `KafkaEventConsumer`, `KafkaProducerConfig`, `KafkaConsumerConfig`, the `EventReceived`/`ExceptionThrown` events and the Guid key serializers.

### Added
- `KafkaOptions` (bootstrap servers, client id, any librdkafka setting, delivery timeout) and `KafkaConsumerOptions` per consumer group, validated at startup.
- Hosted `KafkaConsumerService`: offsets are stored only after the handlers succeed (at least once), in-place retries with exponential backoff, a dead-letter topic (`{topic}.dlq`) with `dlq-*` headers, optional topic creation.
- Idempotent producer (`enable.idempotence=true`, `acks=all`).
- W3C trace context propagation and activities on the `Mehedi.EventBus` source.
- Unit, integration (Testcontainers), functional (ASP.NET Core `WebApplicationFactory`) and k6 smoke and load tests, all run in CI.
- .NET 10 Minimal API sample with a hosted consumer, a Dockerfile and a Docker Compose file with Kafka 4.3 (KRaft).
- Source Link, deterministic CI builds, XML docs and a `.snupkg` symbols package, so you can step into the library while debugging.
- Package tags, project URL and release notes link on NuGet.

## [2.0.6] - 2026-12-15

### Fixed
- The consumer no longer skips messages whose `sender` header matches its own `InstanceId`. Apps that publish events to themselves now receive them.
- Consumers now read JSON case-insensitively with the same options the producer writes with (camelCase). Before, properties of derived events could arrive empty.
- A message whose event type cannot be found now raises `ExceptionThrown` with the type name, instead of a null reference error.

## [2.0.5] - 2026-12-15

### Changed
- Releases are published with NuGet trusted publishing (OIDC). No long-lived API key is stored.
- Versions 2.0.1 to 2.0.4 were not published (failed release runs).

## [2.0.0] - 2026-12-15

### Changed
- **Breaking:** targets `net10.0`. .NET 8 users stay on 1.0.12 (the `net8` branch).
- Confluent.Kafka 2.16.0, Microsoft.Extensions.Logging.Abstractions 10.0.16.

## [1.0.12]

- Last .NET 8 release.

[Unreleased]: https://github.com/rabbicse/mehedi.eventbus.kafka/compare/e71ca06...HEAD
[2.0.6]: https://www.nuget.org/packages/Mehedi.EventBus.Kafka/2.0.6
[2.0.5]: https://www.nuget.org/packages/Mehedi.EventBus.Kafka/2.0.5
[2.0.0]: https://www.nuget.org/packages/Mehedi.EventBus.Kafka/2.0.0
[1.0.12]: https://www.nuget.org/packages/Mehedi.EventBus.Kafka/1.0.12
