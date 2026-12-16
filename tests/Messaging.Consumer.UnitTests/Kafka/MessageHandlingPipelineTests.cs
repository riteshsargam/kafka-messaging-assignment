using Confluent.Kafka;
using Messaging.Consumer.UnitTests.Infrastructure;
using Messaging.Consumer.Worker.Kafka;
using Messaging.Consumer.Worker.Options;
using Messaging.Consumer.Worker.Processing;
using Messaging.Consumer.Worker.Resilience;
using Messaging.Consumer.Worker.Workers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging.Testing;
using Moq;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace Messaging.Consumer.UnitTests.Kafka;

/// <summary>Offset management rules of the per-message pipeline, verified against a mocked Kafka consumer.</summary>
public sealed class MessageHandlingPipelineTests : IDisposable
{
    private readonly Mock<IMessageProcessor> _processor = new();
    private readonly Mock<IDeadLetterPublisher> _deadLetter = new();
    private readonly Mock<IConsumer<string?, byte[]?>> _consumer = new();
    private readonly FakeLogger<MessageHandlingPipeline> _logger = new();
    private readonly ConsumerMetrics _metrics = new();
    private readonly List<string> _calls = [];
    private readonly ServiceProvider _provider;
    private readonly OffsetCommitter _committer;

    public MessageHandlingPipelineTests()
    {
        _provider = new ServiceCollection().AddScoped(_ => _processor.Object).BuildServiceProvider();
        _committer = new OffsetCommitter(_metrics, NullLogger<OffsetCommitter>.Instance);

        _consumer
            .Setup(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()))
            .Callback<IEnumerable<TopicPartitionOffset>>(offsets => _calls.Add($"commit:{string.Join(",", offsets.Select(o => o.Offset.Value))}"));
        _consumer
            .Setup(c => c.Seek(It.IsAny<TopicPartitionOffset>()))
            .Callback<TopicPartitionOffset>(position => _calls.Add($"seek:{position.Offset.Value}"));
        _deadLetter
            .Setup(d => d.PublishAsync(It.IsAny<ConsumedMessage>(), It.IsAny<string>(), It.IsAny<Exception?>(), It.IsAny<CancellationToken>()))
            .Callback(() => _calls.Add("dead-letter"))
            .Returns(Task.CompletedTask);
    }

    public void Dispose() => _provider.Dispose();

    [Fact]
    public async Task HandleAsync_StoredMessage_CommitsNextOffsetAfterProcessing()
    {
        ProcessorReturns(ProcessingResult.Stored(Guid.NewGuid()));

        var result = await CreatePipeline().HandleAsync(_consumer.Object, TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent()), offset: 42));

        Assert.Equal(HandleResult.Completed, result);
        Assert.Equal(["process", "commit:43"], _calls);
        Assert.Equal(1, _metrics.Stored);
    }

    [Fact]
    public async Task HandleAsync_DuplicateMessage_CommitsOffsetAndLogsDuplicate()
    {
        ProcessorReturns(ProcessingResult.Duplicate(Guid.NewGuid()));

        var result = await CreatePipeline().HandleAsync(_consumer.Object, TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent())));

        Assert.Equal(HandleResult.Completed, result);
        Assert.Equal(["process", "commit:43"], _calls);
        Assert.Equal(1, _metrics.Duplicates);
        Assert.Contains(_logger.Collector.GetSnapshot(), r => r.Level == LogLevel.Warning && r.Message.Contains("duplicate skipped", StringComparison.Ordinal));
    }

    [Fact]
    public async Task HandleAsync_InvalidMessage_DeadLettersBeforeCommitting()
    {
        ProcessorReturns(ProcessingResult.Invalid("The message value is not valid JSON"));

        var result = await CreatePipeline().HandleAsync(_consumer.Object, TestRecords.Result(TestRecords.Utf8("{broken")));

        Assert.Equal(HandleResult.Completed, result);
        Assert.Equal(["process", "dead-letter", "commit:43"], _calls);
        _deadLetter.Verify(d => d.PublishAsync(
            It.Is<ConsumedMessage>(m => m.Offset == 42 && m.Topic == TestRecords.Topic),
            "The message value is not valid JSON",
            null,
            It.IsAny<CancellationToken>()));
        Assert.Equal(1, _metrics.DeadLettered);
    }

    [Fact]
    public async Task HandleAsync_DeadLetterPublishFails_DoesNotCommitAndRewinds()
    {
        ProcessorReturns(ProcessingResult.Invalid("invalid"));
        _deadLetter
            .Setup(d => d.PublishAsync(It.IsAny<ConsumedMessage>(), It.IsAny<string>(), It.IsAny<Exception?>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new KafkaException(ErrorCode.Local_MsgTimedOut));

        var result = await CreatePipeline().HandleAsync(_consumer.Object, TestRecords.Result(TestRecords.Utf8("{broken")));

        Assert.Equal(HandleStatus.RetryScheduled, result.Status);
        Assert.Equal(["process", "seek:42"], _calls);
        VerifyNoCommit();
    }

    [Fact]
    public async Task HandleAsync_TransientDatabaseFailure_DoesNotCommitAndRewindsToSameOffset()
    {
        ProcessorThrows(new TimeoutException("database timeout"));

        var result = await CreatePipeline().HandleAsync(_consumer.Object, TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent()), offset: 42));

        Assert.Equal(HandleResult.RetryAfter(TimeSpan.FromMilliseconds(100)), result);
        Assert.Equal(["process", "seek:42"], _calls);
        VerifyNoCommit();
        Assert.Equal(1, _metrics.TransientFailures);
    }

    [Fact]
    public async Task HandleAsync_RepeatedTransientFailures_BacksOffExponentiallyUpToMaximum()
    {
        ProcessorThrows(new TimeoutException("database timeout"));
        var pipeline = CreatePipeline();
        var record = TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent()));

        var delays = new List<double>();
        for (var i = 0; i < 6; i++)
        {
            delays.Add((await pipeline.HandleAsync(_consumer.Object, record)).RetryDelay.TotalMilliseconds);
        }

        Assert.Equal([100, 200, 400, 800, 1000, 1000], delays);
        VerifyNoCommit();
    }

    [Fact]
    public async Task HandleAsync_TransientFailuresThenSuccess_CommitsOnceAfterSuccessAndResetsBackoff()
    {
        _processor
            .SetupSequence(p => p.ProcessAsync(It.IsAny<ConsumedMessage>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new TimeoutException())
            .ThrowsAsync(new TimeoutException())
            .ReturnsAsync(ProcessingResult.Stored(Guid.NewGuid()))
            .ThrowsAsync(new TimeoutException());
        var pipeline = CreatePipeline();
        var record = TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent()), offset: 42);

        await pipeline.HandleAsync(_consumer.Object, record);
        await pipeline.HandleAsync(_consumer.Object, record);
        var success = await pipeline.HandleAsync(_consumer.Object, record);
        var nextFailure = await pipeline.HandleAsync(_consumer.Object, TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent()), offset: 43));

        Assert.Equal(HandleResult.Completed, success);
        Assert.Equal(["seek:42", "seek:42", "commit:43", "seek:43"], _calls);
        Assert.Equal(TimeSpan.FromMilliseconds(100), nextFailure.RetryDelay);
    }

    [Fact]
    public async Task HandleAsync_UnexpectedErrorBelowMaxAttempts_RetriesWithoutCommitting()
    {
        ProcessorThrows(new InvalidOperationException("bug"));
        var pipeline = CreatePipeline(maxAttempts: 3);
        var record = TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent()));

        var first = await pipeline.HandleAsync(_consumer.Object, record);
        var second = await pipeline.HandleAsync(_consumer.Object, record);

        Assert.Equal(HandleStatus.RetryScheduled, first.Status);
        Assert.Equal(HandleStatus.RetryScheduled, second.Status);
        VerifyNoCommit();
        _deadLetter.VerifyNoOtherCalls();
    }

    [Fact]
    public async Task HandleAsync_UnexpectedErrorReachesMaxAttempts_DeadLettersAndCommits()
    {
        ProcessorThrows(new InvalidOperationException("bug"));
        var pipeline = CreatePipeline(maxAttempts: 3);
        var record = TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent()), offset: 42);

        await pipeline.HandleAsync(_consumer.Object, record);
        await pipeline.HandleAsync(_consumer.Object, record);
        var third = await pipeline.HandleAsync(_consumer.Object, record);

        Assert.Equal(HandleResult.Completed, third);
        Assert.Equal(["process", "seek:42", "process", "seek:42", "process", "dead-letter", "commit:43"], _calls);
        _deadLetter.Verify(d => d.PublishAsync(
            It.IsAny<ConsumedMessage>(),
            It.Is<string>(reason => reason.Contains("3 time(s)", StringComparison.Ordinal)),
            It.IsAny<InvalidOperationException>(),
            It.IsAny<CancellationToken>()));
    }

    [Fact]
    public async Task HandleAsync_PermanentFailure_DeadLettersImmediately()
    {
        ProcessorThrows(new InvalidOperationException("constraint violated"));
        var classifier = new Mock<IFailureClassifier>();
        classifier.Setup(c => c.Classify(It.IsAny<Exception>())).Returns(FailureKind.Permanent);

        var result = await CreatePipeline(classifier: classifier.Object).HandleAsync(_consumer.Object, TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent())));

        Assert.Equal(HandleResult.Completed, result);
        Assert.Equal(["process", "dead-letter", "commit:43"], _calls);
    }

    [Fact]
    public async Task HandleAsync_OffsetCommitFails_CompletesAndKeepsOffsetPending()
    {
        ProcessorReturns(ProcessingResult.Stored(Guid.NewGuid()));
        _consumer.Setup(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>())).Throws(new KafkaException(ErrorCode.RebalanceInProgress));

        var result = await CreatePipeline().HandleAsync(_consumer.Object, TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent())));

        Assert.Equal(HandleResult.Completed, result);
        Assert.Equal(1, _committer.PendingCount);
        Assert.Equal(1, _metrics.CommitFailures);
    }

    [Fact]
    public async Task HandleAsync_StoredMessage_LogsWithKafkaPositionAndCorrelationScope()
    {
        ProcessorReturns(ProcessingResult.Stored(Guid.NewGuid()));

        await CreatePipeline().HandleAsync(_consumer.Object, TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent()), offset: 42, correlationId: "corr-99"));

        var record = Assert.Single(_logger.Collector.GetSnapshot(), r => r.Message.StartsWith("Stored message", StringComparison.Ordinal));
        var scopeValues = record.Scopes
            .OfType<IEnumerable<KeyValuePair<string, object?>>>()
            .SelectMany(scope => scope)
            .ToDictionary(pair => pair.Key, pair => pair.Value);
        Assert.Equal(TestRecords.Topic, scopeValues["KafkaTopic"]);
        Assert.Equal(1, scopeValues["KafkaPartition"]);
        Assert.Equal(42L, scopeValues["KafkaOffset"]);
        Assert.Equal("corr-99", scopeValues["CorrelationId"]);
        Assert.True(scopeValues.ContainsKey("MessageId"));
    }

    private MessageHandlingPipeline CreatePipeline(int maxAttempts = 3, IFailureClassifier? classifier = null)
    {
        var options = MsOptions.Create(new ProcessingOptions
        {
            MaxAttemptsForUnexpectedErrors = maxAttempts,
            RetryInitialDelayMs = 100,
            RetryMaxDelayMs = 1000,
            RetryJitterFactor = 0,
        });

        return new MessageHandlingPipeline(
            _provider.GetRequiredService<IServiceScopeFactory>(),
            _deadLetter.Object,
            _committer,
            classifier ?? new FailureClassifier(),
            new ExponentialBackoffCalculator(options),
            _metrics,
            options,
            _logger);
    }

    private void ProcessorReturns(ProcessingResult result) =>
        _processor
            .Setup(p => p.ProcessAsync(It.IsAny<ConsumedMessage>(), It.IsAny<CancellationToken>()))
            .Callback(() => _calls.Add("process"))
            .ReturnsAsync(result);

    private void ProcessorThrows(Exception exception) =>
        _processor
            .Setup(p => p.ProcessAsync(It.IsAny<ConsumedMessage>(), It.IsAny<CancellationToken>()))
            .Callback(() => _calls.Add("process"))
            .ThrowsAsync(exception);

    private void VerifyNoCommit() =>
        _consumer.Verify(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()), Times.Never);
}
