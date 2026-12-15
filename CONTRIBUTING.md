# Contributing

Thanks for helping. Bug reports, docs fixes, tests and features are all welcome.

## Before you start

- For anything bigger than a small fix, open an issue first so we can agree on the approach.
- Check [ROADMAP.md](ROADMAP.md); the item you want may already be planned.

## Set up

You need the .NET 10 SDK and Docker (for the integration and functional tests).

```bash
git clone https://github.com/rabbicse/mehedi.eventbus.kafka.git
cd mehedi.eventbus.kafka
dotnet build
dotnet test
```

Load tests need [k6](https://k6.io/docs/get-started/installation/):

```bash
docker compose -f samples/docker-compose.yml up -d --build
k6 run tests/k6/smoke.js
```

## Rules for changes

- **The wire format is a contract.** The key, JSON value and the `id`, `type` and `sender` headers are read by other services. If you change the producer, change the consumer to match, and keep `Message_follows_the_documented_wire_format` passing. A wire change is a major version.
- **Never filter messages by the `sender` header.** It is for tracing only.
- JSON settings live in `KafkaJsonOptions`. Never change them on one side only.
- Add or update tests with every change. Bug fixes need a test that failed before the fix.
- Do not change `<Version>` in the csproj. CI bumps it on every release.
- Package versions live in `Directory.Packages.props`.

## Pull requests

1. Fork, then create a branch from `master`.
2. Keep the change focused, with a clear description of what and why.
3. Make sure `dotnet test` passes locally.
4. Add a line under `[Unreleased]` in [CHANGELOG.md](CHANGELOG.md).

Every merge to `master` publishes a new version to NuGet.
