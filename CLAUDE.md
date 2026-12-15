# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A single-project .NET 10 class library (`src/Mehedi.EventBus.Kafka`) published to NuGet as `Mehedi.EventBus.Kafka`. It implements the `IEventProducer` / `IEventConsumer` contracts and the `IntegrationEvent` base type from the separate NuGet package `Mehedi.EventBus.Abstractions`; those types are not in this repo. The design is adapted from [SuperSafeBank](https://github.com/mizrael/SuperSafeBank) and [eShop](https://github.com/dotnet/eShop/tree/main/src/EventBus).

## Commands

```bash
dotnet restore
dotnet build --configuration Release --no-restore
dotnet test --configuration Release --no-restore --no-build                 # all suites; needs Docker
dotnet test --project tests/Mehedi.EventBus.Kafka.UnitTests                 # one project
dotnet test --project tests/Mehedi.EventBus.Kafka.UnitTests --filter-method "*Guid_key_round_trips"   # one test
dotnet pack src/Mehedi.EventBus.Kafka/Mehedi.EventBus.Kafka.csproj -c Release -o ./artifacts

docker compose -f samples/docker-compose.yml up -d --build    # Kafka 4.3 + sample API; API_PORT overrides 8080
k6 run tests/k6/smoke.js        # BASE_URL defaults to http://127.0.0.1:8080
k6 run tests/k6/load.js         # PEAK_VUS (default 50); fails if any accepted event is not consumed
```

Tests use xUnit v3 on Microsoft.Testing.Platform (`global.json` sets the runner), so `dotnet test` takes MTP options (`--project`, `--filter-method`), not VSTest ones. Package versions are central in `Directory.Packages.props`; shared test settings are in `tests/Directory.Build.props`. Integration and functional tests start one Kafka container per test assembly (an xUnit assembly fixture) and give each test its own topic and consumer group. The functional tests host `samples/Mehedi.EventBus.Kafka.Sample.Api` through `WebApplicationFactory<Program>`, so changes to the sample's endpoints can break them. On Windows, k6 resolves `localhost` to IPv6 first, which can reach a different process on the same port: use `127.0.0.1`.

## Architecture: the wire format

`KafkaEventProducer` and `KafkaEventConsumer` share an implicit message contract. If you change one side, change the other to match:

- **Key**: `IntegrationEvent.Id` (a `Guid`). `KeySerializer<T>` writes it with `Guid.ToByteArray()`, and `GuidDeserializer` reads it back with `new Guid(bytes)`. `KeyDeserializerFactory` only supports `Guid`.
- **Value**: the event serialized as JSON with System.Text.Json, using the runtime type and camelCase naming.
- **Headers**: `id`, `sender` (the producer's `InstanceId`) and `type` (the event's `AssemblyQualifiedName`).
- **Consumer dispatch**: the `sender` header is for tracing only. The consumer must never skip a message because of it: apps publish to themselves (ambs-backend dropped this library over that bug in 1.x). It resolves the CLR type with `Type.GetType(type header)`, which means the consuming app must reference the assembly that defines the event. It then raises the `EventReceived` event. Errors raise `ExceptionThrown`, and cancellation raises `ConsumerStopped`.
- Both sides use `KafkaJsonOptions.Options` (camelCase, case-insensitive read). Change JSON settings there, never on one side only.

Configuration comes in through the immutable records `KafkaProducerConfig` and `KafkaConsumerConfig`. Their constructors reject null or whitespace values. The Confluent client settings (acks=all, auto-commit, earliest offset, auto-create topics, debug logging) are hardcoded in the producer and consumer field initializers.

## Release process

- `.github/workflows/build.yml` runs restore, build and test on pushes and PRs to `master`.
- The `net8` branch is a frozen snapshot of the last .NET 8 release (1.0.12). `master` targets `net10.0` from 2.0.0 on.
- `.github/workflows/publish.yml` runs after a successful build. It **bumps the `<Version>` in the csproj automatically**, commits that change to `master` as `github-actions`, then packs the package and pushes it to NuGet with trusted publishing (`NuGet/login` exchanges the job's OIDC token for a short-lived key; no API-key secret). Do not bump the version by hand. Pull before pushing, because CI adds version-bump commits to `master`.
- The csproj packs the root `README.md` and `LICENSE` into the package.
