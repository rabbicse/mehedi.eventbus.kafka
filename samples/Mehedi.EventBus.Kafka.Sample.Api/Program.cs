using Mehedi.EventBus;
using Mehedi.EventBus.Kafka;
using Mehedi.EventBus.Kafka.Sample.Api;
using Microsoft.Extensions.Options;

var builder = WebApplication.CreateBuilder(args);

// 1. Configuration: "Kafka" section in appsettings.json or environment variables (Kafka__BootstrapServers=...).
builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection("Kafka"));

// 2. Producer: one shared instance per app. It is thread-safe.
builder.Services.AddSingleton(sp =>
{
    var o = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
    return new KafkaProducerConfig(o.BootstrapServers, o.Topic, o.InstanceId);
});
builder.Services.AddSingleton<IEventProducer, KafkaEventProducer>();

// 3. Consumer: registered here, started by a hosted service.
builder.Services.AddSingleton(sp =>
{
    var o = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
    return new KafkaConsumerConfig(o.BootstrapServers, o.Topic, o.ConsumerGroup, o.InstanceId);
});
builder.Services.AddSingleton<KafkaEventConsumer>();
builder.Services.AddHostedService<OrderEventsConsumer>();

builder.Services.AddSingleton<ReceivedEventStore>();
builder.Services.AddHealthChecks();

var app = builder.Build();

// Publish an event.
app.MapPost("/orders", async (CreateOrderRequest request, IEventProducer producer, ReceivedEventStore store, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(request.CustomerId) || request.Amount <= 0)
        return Results.ValidationProblem(new Dictionary<string, string[]>
        {
            ["order"] = ["CustomerId is required and Amount must be greater than 0."]
        });

    var @event = new OrderCreatedIntegrationEvent(request.CustomerId, request.Amount);
    var published = await producer.PublishAsync(@event, ct);
    if (!published)
        return Results.Problem("The event was not persisted by Kafka.", statusCode: StatusCodes.Status503ServiceUnavailable);

    store.MarkPublished();
    return Results.Accepted($"/orders/{@event.Id}", new { id = @event.Id });
});

// See whether this app has consumed the event yet.
app.MapGet("/orders/{id:guid}", (Guid id, ReceivedEventStore store) =>
    store.TryGet(id, out var @event) ? Results.Ok(@event) : Results.NotFound());

app.MapGet("/stats", (ReceivedEventStore store) => new { published = store.Published, received = store.Received });

app.MapHealthChecks("/health");

app.Run();

public sealed record CreateOrderRequest(string CustomerId, decimal Amount);

// Lets WebApplicationFactory<Program> find this app in the functional tests.
public partial class Program;
