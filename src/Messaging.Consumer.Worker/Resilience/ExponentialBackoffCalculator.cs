using Messaging.Consumer.Worker.Options;
using Microsoft.Extensions.Options;

namespace Messaging.Consumer.Worker.Resilience;

public interface IRetryDelayCalculator
{
    /// <summary>Delay before retry number <paramref name="attempt"/> (1-based).</summary>
    TimeSpan GetDelay(int attempt);
}

/// <summary>Exponential backoff with jitter: initial × 2^(attempt − 1), capped at the maximum, ± the jitter factor.</summary>
public sealed class ExponentialBackoffCalculator : IRetryDelayCalculator
{
    private readonly ProcessingOptions _options;
    private readonly Random _random;

    public ExponentialBackoffCalculator(IOptions<ProcessingOptions> options)
        : this(options, Random.Shared)
    {
    }

    internal ExponentialBackoffCalculator(IOptions<ProcessingOptions> options, Random random)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options.Value;
        _random = random;
    }

    public TimeSpan GetDelay(int attempt)
    {
        var exponent = Math.Clamp(attempt, 1, 31) - 1;
        var baseDelayMs = Math.Min(_options.RetryInitialDelayMs * Math.Pow(2, exponent), _options.RetryMaxDelayMs);
        var jitterMs = baseDelayMs * _options.RetryJitterFactor * ((_random.NextDouble() * 2) - 1);
        return TimeSpan.FromMilliseconds(Math.Clamp(baseDelayMs + jitterMs, 0, _options.RetryMaxDelayMs));
    }
}
