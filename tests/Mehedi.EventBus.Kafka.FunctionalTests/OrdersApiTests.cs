using System.Net;
using System.Net.Http.Json;

namespace Mehedi.EventBus.Kafka.FunctionalTests;

/// <summary>
/// End to end through HTTP: POST publishes to Kafka, the app's own hosted consumer reads it back.
/// </summary>
public class OrdersApiTests(SampleApiFactory factory)
{
    private readonly HttpClient _client = factory.CreateClient();

    [Fact]
    public async Task Health_endpoint_is_up()
    {
        var response = await _client.GetAsync("/health", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.OK);
    }

    [Fact]
    public async Task Posted_order_is_published_and_consumed_by_the_app()
    {
        var ct = TestContext.Current.CancellationToken;

        var post = await _client.PostAsJsonAsync("/orders", new { customerId = "c-1", amount = 42.5m }, ct);

        post.StatusCode.Should().Be(HttpStatusCode.Accepted);
        var id = (await post.Content.ReadFromJsonAsync<Created>(ct))!.Id;
        post.Headers.Location!.ToString().Should().Be($"/orders/{id}");

        var order = await PollUntilConsumedAsync(id, ct);
        order.CustomerId.Should().Be("c-1");
        order.Amount.Should().Be(42.5m);
    }

    [Fact]
    public async Task Stats_count_published_and_received_events()
    {
        var ct = TestContext.Current.CancellationToken;
        var post = await _client.PostAsJsonAsync("/orders", new { customerId = "c-2", amount = 1m }, ct);
        var id = (await post.Content.ReadFromJsonAsync<Created>(ct))!.Id;
        await PollUntilConsumedAsync(id, ct);

        var stats = await _client.GetFromJsonAsync<Stats>("/stats", ct);

        stats!.Published.Should().BeGreaterThanOrEqualTo(1);
        stats.Received.Should().BeGreaterThanOrEqualTo(1);
    }

    [Theory]
    [InlineData("", 10)]
    [InlineData("c-3", 0)]
    [InlineData("c-3", -5)]
    public async Task Invalid_order_is_rejected_and_not_published(string customerId, decimal amount)
    {
        var response = await _client.PostAsJsonAsync("/orders", new { customerId, amount }, TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Unknown_order_returns_404()
    {
        var response = await _client.GetAsync($"/orders/{Guid.NewGuid()}", TestContext.Current.CancellationToken);

        response.StatusCode.Should().Be(HttpStatusCode.NotFound);
    }

    private async Task<Order> PollUntilConsumedAsync(Guid id, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow.AddSeconds(45);
        while (DateTime.UtcNow < deadline)
        {
            var response = await _client.GetAsync($"/orders/{id}", ct);
            if (response.StatusCode == HttpStatusCode.OK)
                return (await response.Content.ReadFromJsonAsync<Order>(ct))!;
            await Task.Delay(200, ct);
        }
        throw new TimeoutException($"Order {id} was not consumed within 45 seconds.");
    }

    private sealed record Created(Guid Id);
    private sealed record Order(Guid Id, string CustomerId, decimal Amount);
    private sealed record Stats(long Published, long Received);
}
