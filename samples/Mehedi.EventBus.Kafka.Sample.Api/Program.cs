using Mehedi.EventBus;
using Mehedi.EventBus.Kafka;
using Mehedi.EventBus.Kafka.Sample.Api;

var builder = WebApplication.CreateBuilder(args);

// "Kafka" section: BootstrapServers for the library, plus this sample's Topic and ConsumerGroup.
var kafka = builder.Configuration.GetSection("Kafka");
var topic = kafka["Topic"] ?? "orders";

builder.Services.AddEventBus(bus => bus
    .AddKafka(kafka)                                                       // producer: IEventProducer / IEventPublisher
    .AddHandler<OrderCreatedIntegrationEvent, OrderCreatedHandler>()       // registers the event name too
    .AddKafkaConsumer(consumer =>                                          // a hosted consumer group
    {
        consumer.GroupId = kafka["ConsumerGroup"] ?? "sample-api";
        consumer.Topics = [topic];
        consumer.CreateMissingTopics = true;
    }));

builder.Services.AddSingleton<ReceivedEventStore>();
builder.Services.AddHealthChecks();

var app = builder.Build();

// Publish an event. The customer id is the partition key, so one customer's orders stay in order.
app.MapPost("/orders", async (CreateOrderRequest request, IEventPublisher publisher, ReceivedEventStore store, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(request.CustomerId) || request.Amount <= 0)
    {
        return Results.ValidationProblem(new Dictionary<string, string[]>
        {
            ["order"] = ["CustomerId is required and Amount must be greater than 0."],
        });
    }

    var @event = new OrderCreatedIntegrationEvent(request.CustomerId, request.Amount);
    try
    {
        await publisher.PublishAsync(topic, request.CustomerId, @event, ct);
    }
    catch (EventBusException exception)
    {
        return Results.Problem(exception.Message, statusCode: StatusCodes.Status503ServiceUnavailable);
    }

    store.MarkPublished();
    return Results.Accepted($"/orders/{@event.EventId}", new { id = @event.EventId });
});

// See whether this app has consumed the event yet.
app.MapGet("/orders/{id:guid}", (Guid id, ReceivedEventStore store) =>
    store.TryGet(id, out var e) ? Results.Ok(new { id = e!.EventId, e.CustomerId, e.Amount, e.OccurredOnUtc }) : Results.NotFound());

app.MapGet("/stats", (ReceivedEventStore store) => new { published = store.Published, received = store.Received });

app.MapHealthChecks("/health");

app.Run();

public sealed record CreateOrderRequest(string CustomerId, decimal Amount);

// Lets WebApplicationFactory<Program> find this app in the functional tests.
public partial class Program;
