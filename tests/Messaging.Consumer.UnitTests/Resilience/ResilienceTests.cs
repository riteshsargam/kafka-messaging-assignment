using System.Data.Common;
using System.Net.Sockets;
using Confluent.Kafka;
using Messaging.Consumer.Worker.Options;
using Messaging.Consumer.Worker.Persistence;
using Messaging.Consumer.Worker.Resilience;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace Messaging.Consumer.UnitTests.Resilience;

public sealed class ResilienceTests
{
    public static TheoryData<Exception, FailureKind> Failures => new()
    {
        { new TimeoutException(), FailureKind.Transient },
        { new IOException("connection reset"), FailureKind.Transient },
        { new SocketException(10061), FailureKind.Transient },
        { new TestDbException("server unavailable"), FailureKind.Transient },
        { new KafkaException(ErrorCode.Local_Transport), FailureKind.Transient },
        { new KafkaException(new Error(ErrorCode.Local_Fatal, "fatal", isFatal: true)), FailureKind.Unknown },
        { new InvalidOperationException("bug"), FailureKind.Unknown },
        { new NullReferenceException(), FailureKind.Unknown },
        { new InvalidOperationException("wrapped", new TimeoutException()), FailureKind.Transient },
        { new AggregateException(new ArgumentException("a"), new IOException("b")), FailureKind.Transient },
    };

    [Theory]
    [MemberData(nameof(Failures))]
    public void Classify_Exception_ReturnsExpectedKind(Exception exception, FailureKind expected)
    {
        Assert.Equal(expected, new FailureClassifier().Classify(exception));
    }

    [Theory]
    [InlineData(515)]
    [InlineData(547)]
    [InlineData(2628)]
    [InlineData(8152)]
    [InlineData(8114)]
    public void IsPermanentDataError_DataErrorNumber_ReturnsTrue(int number)
    {
        Assert.True(SqlErrorCodes.IsPermanentDataError(number));
    }

    [Theory]
    [InlineData(-2)]    // timeout
    [InlineData(53)]    // server not found
    [InlineData(1205)]  // deadlock victim
    [InlineData(4060)]  // cannot open database
    [InlineData(942)]   // database offline
    [InlineData(18456)] // login failed
    [InlineData(2627)]  // unique violation: handled as a duplicate by the repository
    public void IsPermanentDataError_ConnectivityOrConcurrencyErrorNumber_ReturnsFalse(int number)
    {
        Assert.False(SqlErrorCodes.IsPermanentDataError(number));
    }

    [Fact]
    public void GetDelay_WithoutJitter_DoublesFromInitialDelay()
    {
        var calculator = CreateCalculator(jitter: 0);

        Assert.Equal(
            [100, 200, 400, 800],
            Enumerable.Range(1, 4).Select(attempt => calculator.GetDelay(attempt).TotalMilliseconds));
    }

    [Theory]
    [InlineData(5)]
    [InlineData(31)]
    [InlineData(int.MaxValue)]
    public void GetDelay_LargeAttempt_IsCappedAtMaximum(int attempt)
    {
        Assert.Equal(TimeSpan.FromMilliseconds(1000), CreateCalculator(jitter: 0).GetDelay(attempt));
    }

    [Fact]
    public void GetDelay_AttemptBelowOne_UsesInitialDelay()
    {
        Assert.Equal(TimeSpan.FromMilliseconds(100), CreateCalculator(jitter: 0).GetDelay(0));
    }

    [Fact]
    public void GetDelay_WithJitter_StaysWithinJitterRangeAndMaximum()
    {
        var calculator = CreateCalculator(jitter: 0.2, seed: 1234);

        var firstAttempt = Enumerable.Range(0, 500).Select(_ => calculator.GetDelay(1).TotalMilliseconds).ToList();
        var cappedAttempt = Enumerable.Range(0, 500).Select(_ => calculator.GetDelay(10).TotalMilliseconds).ToList();

        Assert.All(firstAttempt, delay => Assert.InRange(delay, 80, 120));
        Assert.True(firstAttempt.Distinct().Count() > 1);
        Assert.All(cappedAttempt, delay => Assert.InRange(delay, 800, 1000));
    }

    private static ExponentialBackoffCalculator CreateCalculator(double jitter, int seed = 42) =>
        new(
            MsOptions.Create(new ProcessingOptions { RetryInitialDelayMs = 100, RetryMaxDelayMs = 1000, RetryJitterFactor = jitter }),
            new Random(seed));

    private sealed class TestDbException(string message) : DbException(message);
}
