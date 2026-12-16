using System.Collections.Concurrent;

namespace Mehedi.EventBus.Kafka.IntegrationTests;

[EventName("it.payment-received.v1")]
public sealed record PaymentReceived(string AccountId, int Sequence) : IntegrationEvent;

[EventName("it.payment-refused.v1")]
public sealed record PaymentRefused(string AccountId) : IntegrationEvent;

[EventName("it.slow-once.v1")]
public sealed record SlowOnce(string AccountId) : IntegrationEvent;

[EventName("it.something-else.v1")]
public sealed record SomethingElse : IntegrationEvent;

/// <summary>What the handlers saw, shared with the test.</summary>
public sealed class Inbox
{
    public ConcurrentQueue<(PaymentReceived Event, ConsumeContext Context)> Received { get; } = new();

    public int RefusedAttempts;

    public int SlowAttempts;

    /// <summary>How long <see cref="SlowOnceHandler"/> takes the first time it runs.</summary>
    public TimeSpan FirstSlowDelay { get; set; }

    /// <summary>Whether the slow first call stops when the consumer shuts down (a well-behaved handler) or runs on.</summary>
    public bool SlowHonorsCancellation { get; set; }

    /// <summary>Completes when <see cref="SlowOnceHandler"/> starts its first attempt.</summary>
    public TaskCompletionSource SlowStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public async Task WaitForAsync(Func<Inbox, bool> condition, CancellationToken cancellationToken, int seconds = 60)
    {
        var deadline = DateTime.UtcNow.AddSeconds(seconds);
        while (!condition(this))
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException("The expected messages did not arrive in time.");
            }

            await Task.Delay(100, cancellationToken);
        }
    }
}

public sealed class PaymentReceivedHandler(Inbox inbox) : IIntegrationEventHandler<PaymentReceived>
{
    public Task HandleAsync(PaymentReceived @event, ConsumeContext context, CancellationToken cancellationToken)
    {
        inbox.Received.Enqueue((@event, context));
        return Task.CompletedTask;
    }
}

public sealed class AlwaysFailingPaymentRefusedHandler(Inbox inbox) : IIntegrationEventHandler<PaymentRefused>
{
    public Task HandleAsync(PaymentRefused @event, ConsumeContext context, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref inbox.RefusedAttempts);
        throw new InvalidOperationException("cannot handle refusals");
    }
}

/// <summary>Slow on its first call only.</summary>
public sealed class SlowOnceHandler(Inbox inbox) : IIntegrationEventHandler<SlowOnce>
{
    public async Task HandleAsync(SlowOnce @event, ConsumeContext context, CancellationToken cancellationToken)
    {
        if (Interlocked.Increment(ref inbox.SlowAttempts) == 1)
        {
            inbox.SlowStarted.TrySetResult();
            await Task.Delay(inbox.FirstSlowDelay, inbox.SlowHonorsCancellation ? cancellationToken : CancellationToken.None);
        }
    }
}
