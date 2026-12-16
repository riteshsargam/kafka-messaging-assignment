using Messaging.Publisher.Api.Idempotency;
using Messaging.Publisher.Api.Kafka;
using Messaging.Publisher.Api.Options;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace Messaging.Publisher.UnitTests.Services;

public sealed class HybridCacheIdempotencyStoreTests : IDisposable
{
    private readonly ServiceProvider _provider = new ServiceCollection().AddHybridCache().Services.BuildServiceProvider();

    public void Dispose() => _provider.Dispose();

    [Fact]
    public async Task GetOrPublishAsync_ConcurrentRequestsWithSameKey_PublishesExactlyOnce()
    {
        var store = new HybridCacheIdempotencyStore(_provider.GetRequiredService<HybridCache>(), MsOptions.Create(new IdempotencyOptions()));
        var publishCount = 0;
        var gate = new TaskCompletionSource();

        async Task<PublishResult> PublishAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref publishCount);
            await gate.Task.WaitAsync(cancellationToken);
            return new PublishResult(Guid.NewGuid(), "messages", 0, 1);
        }

        var requests = Enumerable.Range(0, 20)
            .Select(_ => store.GetOrPublishAsync("same-key", "fingerprint", PublishAsync, CancellationToken.None))
            .ToArray();
        gate.SetResult();
        var outcomes = await Task.WhenAll(requests);

        Assert.Equal(1, publishCount);
        Assert.Single(outcomes.Select(o => o.Result.MessageId).Distinct());
        Assert.Single(outcomes, o => !o.IsReplay);
    }

    [Fact]
    public void RequestFingerprint_DifferentFieldSplit_ProducesDifferentHashes()
    {
        Assert.NotEqual(RequestFingerprint.Compute("ab", "c"), RequestFingerprint.Compute("a", "bc"));
        Assert.Equal(RequestFingerprint.Compute("sender", "content"), RequestFingerprint.Compute("sender", "content"));
    }
}
