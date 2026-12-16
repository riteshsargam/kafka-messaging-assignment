using System.ComponentModel;
using Messaging.Publisher.Api.Kafka;
using Messaging.Publisher.Api.Options;
using Messaging.Publisher.Api.Services;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.Api.Idempotency;

/// <summary>Remembers the result of requests sent with an <c>Idempotency-Key</c> header.</summary>
public interface IIdempotencyStore
{
    /// <summary>Returns the stored result for <paramref name="key"/>, or runs <paramref name="publish"/> once and stores its result.</summary>
    /// <exception cref="IdempotencyKeyConflictException">The key was already used for a different payload.</exception>
    Task<PublishOutcome> GetOrPublishAsync(
        string key,
        string requestFingerprint,
        Func<CancellationToken, Task<PublishResult>> publish,
        CancellationToken cancellationToken);
}

[ImmutableObject(true)]
public sealed record IdempotencyRecord(string RequestFingerprint, PublishResult Result);

/// <summary>
/// <see cref="HybridCache"/>-backed store. HybridCache runs the factory only once for concurrent requests with the
/// same key (stampede protection), so parallel retries cannot publish twice. Failed publishes are not cached.
/// The cache is in-memory; add a distributed cache (for example Redis) to share keys across instances.
/// </summary>
public sealed class HybridCacheIdempotencyStore(HybridCache cache, IOptions<IdempotencyOptions> options) : IIdempotencyStore
{
    public async Task<PublishOutcome> GetOrPublishAsync(
        string key,
        string requestFingerprint,
        Func<CancellationToken, Task<PublishResult>> publish,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ArgumentNullException.ThrowIfNull(publish);

        var expiration = TimeSpan.FromMinutes(options.Value.ExpirationMinutes);
        var entryOptions = new HybridCacheEntryOptions { Expiration = expiration, LocalCacheExpiration = expiration };
        var createdByThisRequest = false;

        var record = await cache.GetOrCreateAsync<IdempotencyRecord>(
            $"publisher:idempotency:{key}",
            async token =>
            {
                var result = await publish(token);
                createdByThisRequest = true;
                return new IdempotencyRecord(requestFingerprint, result);
            },
            entryOptions,
            cancellationToken: cancellationToken);

        if (!string.Equals(record.RequestFingerprint, requestFingerprint, StringComparison.Ordinal))
        {
            throw new IdempotencyKeyConflictException(key);
        }

        return new PublishOutcome(record.Result, IsReplay: !createdByThisRequest);
    }
}

/// <summary>The idempotency key was reused with a different payload. Mapped to 422 Unprocessable Entity.</summary>
public sealed class IdempotencyKeyConflictException(string idempotencyKey)
    : Exception($"The idempotency key '{idempotencyKey}' was already used with a different request payload.")
{
    public string IdempotencyKey { get; } = idempotencyKey;
}
