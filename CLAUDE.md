# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A single-project class library, targeting `net8.0` and `net10.0`, (`src/Mehedi.EventBus.Kafka`) published to NuGet as `Mehedi.EventBus.Kafka`. It is the Kafka transport for the separate NuGet package `Mehedi.EventBus.Abstractions` (3.1): it implements `IEventProducer` and feeds received messages to that package's `IMessageDispatcher`. `IntegrationEvent`, `IEventPublisher`, `IIntegrationEventHandler<T>`, `EventBusBuilder` and `EventHeaders` live there, not in this repo. The design is adapted from [SuperSafeBank](https://github.com/mizrael/SuperSafeBank) and [eShop](https://github.com/dotnet/eShop/tree/main/src/EventBus).

## Commands

```bash
dotnet restore
dotnet build --configuration Release --no-restore
dotnet test --configuration Release --no-restore --no-build                 # all suites; needs Docker
dotnet test --project tests/Mehedi.EventBus.Kafka.UnitTests                 # one project
dotnet test --project tests/Mehedi.EventBus.Kafka.UnitTests --filter-method "*retried_in_place*"   # one test
dotnet pack src/Mehedi.EventBus.Kafka/Mehedi.EventBus.Kafka.csproj -c Release -o ./artifacts

docker compose -f samples/docker-compose.yml up -d --build    # Kafka 4.3 + sample API; API_PORT overrides 8080
k6 run tests/k6/smoke.js        # BASE_URL defaults to http://127.0.0.1:8080
k6 run tests/k6/load.js         # PEAK_VUS (default 50); fails if any accepted event is not consumed
```

Tests use xUnit v3 on Microsoft.Testing.Platform (`global.json` sets the runner), so `dotnet test` takes MTP options (`--project`, `--filter-method`), not VSTest ones. Package versions are central in `Directory.Packages.props`; shared test settings are in `tests/Directory.Build.props`. Integration and functional tests start one Kafka container per test assembly (an xUnit assembly fixture) and give each test its own topic and consumer group. The functional tests host `samples/Mehedi.EventBus.Kafka.Sample.Api` through `WebApplicationFactory<Program>`, so changes to the sample's endpoints can break them. On Windows, k6 resolves `localhost` to IPv6 first, which can reach a different process on the same port: use `127.0.0.1`.

## Architecture

- `EventBusBuilderExtensions`: `bus.AddKafka(section | Action<KafkaOptions>)` registers `KafkaEventProducer` as `IEventProducer`; `bus.AddKafkaConsumer(Action<KafkaConsumerOptions>)` adds one `KafkaConsumerService` (hosted) per consumer group. Options are validated on start (DataAnnotations).
- `KafkaEventProducer`: idempotent producer, `acks=all`, string keys, `byte[]` values; throws `EventBusException` when delivery fails. Disposal must stay idempotent (DI disposes it through two registrations).
- `KafkaConsumerService`: runs the poll loop on a long-running thread with `enable.auto.offset.store=false`. `ProcessAsync` dispatches one message, retries in place with backoff (later messages of the partition wait, preserving per-key order), then dead-letters to `DeadLetterTopic` (`{topic}.dlq`, `dlq-*` headers) or, if that is null, throws and stops. The offset is stored only after `ProcessAsync` returns.

Wire format (shared with any non-.NET service, so change it deliberately): key = the caller's partition key (UTF-8); value = System.Text.Json (web defaults, from the Abstractions serializer); headers = `event-name`, `event-id`, `occurred-on` (ISO 8601) and W3C `traceparent`/`tracestate` (`KafkaHeaders`). Events are resolved by `event-name`, never by .NET type name. Consumers must never skip a message because it came from the same app.

## Release process

- `.github/workflows/build.yml` runs restore, build and test on pushes and PRs to `master`.
- `master` targets `net8.0` and `net10.0` from 3.2.0 (2.x and 3.0–3.1 were `net10.0` only). The `net8` branch is a frozen snapshot of the old 1.x API (1.0.12).
- Unit and integration tests run on both runtimes (`tests/Directory.Build.props`). The functional tests host the `net10.0` sample, so they run on `net10.0` only. `Microsoft.Extensions.*` versions in `Directory.Packages.props` depend on the target: 8.0.x for `net8.0`. Keep it that way, so .NET 8 apps aren't pushed onto the 10.0 libraries. Note that the 8.0 logging source generator only finds a logger in a field, not a primary-constructor parameter.
- `.github/workflows/publish.yml` runs after a successful "Build and Test" of a **push to `master`** (never after a pull-request build), or by hand. If nuget.org doesn't have the csproj `<Version>` yet, it publishes that version; otherwise it publishes the next patch. It skips publishing when nothing in `src/`, `Directory.Packages.props`, `README.md` or `LICENSE` changed since the last `v*` tag (a manual run always publishes). Only after a successful push does it commit the bump to `master` as `github-actions` and push the tag `v<version>`. It uses trusted publishing (`NuGet/login` exchanges the job's OIDC token for a short-lived key; no API-key secret), and the nuget.org policy names this workflow file, so renaming it breaks publishing. For a patch, leave the version alone; for a new minor or major, set `<Version>` to it exactly (for example 3.1.0). Pull before pushing, because CI adds version-bump commits to `master`.
- `.github/dependabot.yml` takes only patch updates for `Microsoft.Extensions.*` and `Microsoft.AspNetCore.*`, because their versions are pinned per target framework. Raise those versions by hand, in both groups.
- The package depends on the published `Mehedi.EventBus.Abstractions` (version in `Directory.Packages.props`); a version that isn't on nuget.org fails restore.
- The csproj packs the root `README.md` and `LICENSE` into the package.
