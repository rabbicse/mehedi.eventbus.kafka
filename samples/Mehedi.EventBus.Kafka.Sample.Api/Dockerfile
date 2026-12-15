# Build from the repository root:
#   docker build -f samples/Mehedi.EventBus.Kafka.Sample.Api/Dockerfile -t eventbus-sample .
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /repo
COPY Directory.Packages.props ./
COPY src/ src/
COPY samples/ samples/
RUN dotnet publish samples/Mehedi.EventBus.Kafka.Sample.Api/Mehedi.EventBus.Kafka.Sample.Api.csproj -c Release -o /app

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app .
ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "Mehedi.EventBus.Kafka.Sample.Api.dll"]
