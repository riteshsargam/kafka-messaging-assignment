using System.Collections.Concurrent;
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

namespace Messaging.Consumer.UnitTests.Workers;

public sealed class MessageConsumerWorkerTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

    private readonly ConsumerMetrics _metrics = new();
    private readonly FakeLogger<MessageConsumerWorker> _logger = new();
    private readonly Mock<IDeadLetterTopicInitializer> _deadLetterTopic = new();

    public MessageConsumerWorkerTests()
    {
        _deadLetterTopic.Setup(d => d.EnsureTopicExistsAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
    }

    [Fact]
    public async Task Worker_FailedMessage_IsRetriedBeforeLaterMessagesAndNeverSkipped()
    {
        var partitionLog = Enumerable.Range(0, 3).Select(i => TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent()), offset: i, partition: 0)).ToArray();
        var consumer = CreatePartitionConsumer(partitionLog, out var commits);
        var processed = new ConcurrentQueue<long>();
        var attempts = new ConcurrentDictionary<long, int>();
        var processor = new Mock<IMessageProcessor>();
        processor
            .Setup(p => p.ProcessAsync(It.IsAny<ConsumedMessage>(), It.IsAny<CancellationToken>()))
            .Returns((ConsumedMessage message, CancellationToken _) =>
            {
                processed.Enqueue(message.Offset);
                var attempt = attempts.AddOrUpdate(message.Offset, 1, (_, previous) => previous + 1);
                return message.Offset == 1 && attempt == 1
                    ? Task.FromException<ProcessingResult>(new TimeoutException("database timeout"))
                    : Task.FromResult(ProcessingResult.Stored(Guid.NewGuid()));
            });

        using var provider = new ServiceCollection().AddScoped(_ => processor.Object).BuildServiceProvider();
        var factory = FactoryReturning(consumer.Object);
        using var worker = CreateWorker(factory.Object, CreateRealPipeline(provider));

        await worker.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => commits.Count >= 3);
        await worker.StopAsync(CancellationToken.None);

        Assert.Equal([0L, 1L, 1L, 2L], processed);
        Assert.Equal([1L, 2L, 3L], commits);
    }

    [Fact]
    public async Task StopAsync_RunningWorker_ClosesConsumerAndLeavesGroup()
    {
        var consumer = IdleConsumer();
        var factory = FactoryReturning(consumer.Object);
        using var worker = CreateWorker(factory.Object, Mock.Of<IMessageHandlingPipeline>());

        await worker.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => consumer.Invocations.Any(i => i.Method.Name == nameof(IConsumer<string, byte[]>.Subscribe)));
        await worker.StopAsync(CancellationToken.None);

        consumer.Verify(c => c.Subscribe("messages"), Times.Once);
        consumer.Verify(c => c.Close(), Times.Once);
        consumer.Verify(c => c.Dispose(), Times.Once);
        Assert.Contains(_logger.Collector.GetSnapshot(), r => r.Message.Contains("left consumer group", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Worker_TopicDoesNotExistYet_KeepsPollingAndProcessesMessagesOnceAvailable()
    {
        var consumer = new Mock<IConsumer<string?, byte[]?>>();
        var calls = 0;
        consumer
            .Setup(c => c.Consume(It.IsAny<TimeSpan>()))
            .Returns(() =>
            {
                var call = Interlocked.Increment(ref calls);
                if (call <= 3)
                {
                    throw new ConsumeException(new ConsumeResult<byte[], byte[]>(), new Error(ErrorCode.UnknownTopicOrPart, "Unknown topic or partition"));
                }

                Thread.Sleep(5);
                return call == 4 ? TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent())) : null!;
            });
        SetupHeartbeatQueries(consumer);
        var pipeline = new Mock<IMessageHandlingPipeline>();
        pipeline.Setup(p => p.HandleAsync(It.IsAny<IConsumer<string?, byte[]?>>(), It.IsAny<ConsumeResult<string?, byte[]?>>())).ReturnsAsync(HandleResult.Completed);
        using var worker = CreateWorker(FactoryReturning(consumer.Object).Object, pipeline.Object);

        await worker.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => pipeline.Invocations.Any(i => i.Method.Name == nameof(IMessageHandlingPipeline.HandleAsync)));
        await worker.StopAsync(CancellationToken.None);

        Assert.Single(_logger.Collector.GetSnapshot(), r => r.Level == LogLevel.Warning && r.Message.Contains("does not exist yet", StringComparison.Ordinal));
        Assert.False(worker.ExecuteTask!.IsFaulted);
    }

    [Fact]
    public async Task Worker_FatalConsumerError_RecreatesConsumer()
    {
        var failing = new Mock<IConsumer<string?, byte[]?>>();
        failing
            .Setup(c => c.Consume(It.IsAny<TimeSpan>()))
            .Throws(new ConsumeException(new ConsumeResult<byte[], byte[]>(), new Error(ErrorCode.Local_Fatal, "fatal error", isFatal: true)));
        var healthy = IdleConsumer();
        var factory = new Mock<IKafkaConsumerFactory>();
        factory.SetupSequence(f => f.Create(It.IsAny<IConsumerEventsObserver>())).Returns(failing.Object).Returns(healthy.Object);
        using var worker = CreateWorker(factory.Object, Mock.Of<IMessageHandlingPipeline>());

        await worker.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => healthy.Invocations.Any(i => i.Method.Name == nameof(IConsumer<string, byte[]>.Subscribe)));
        await worker.StopAsync(CancellationToken.None);

        factory.Verify(f => f.Create(It.IsAny<IConsumerEventsObserver>()), Times.Exactly(2));
        failing.Verify(c => c.Close(), Times.Once);
        failing.Verify(c => c.Dispose(), Times.Once);
    }

    [Fact]
    public async Task Worker_UnexpectedExceptionInLoop_RecreatesConsumerAndKeepsHostRunning()
    {
        var first = new Mock<IConsumer<string?, byte[]?>>();
        first.Setup(c => c.Consume(It.IsAny<TimeSpan>())).Returns(TestRecords.Result(TestRecords.Json(TestRecords.ValidEvent())));
        SetupHeartbeatQueries(first);
        var second = IdleConsumer();
        var factory = new Mock<IKafkaConsumerFactory>();
        factory.SetupSequence(f => f.Create(It.IsAny<IConsumerEventsObserver>())).Returns(first.Object).Returns(second.Object);
        var pipeline = new Mock<IMessageHandlingPipeline>();
        pipeline
            .Setup(p => p.HandleAsync(It.IsAny<IConsumer<string?, byte[]?>>(), It.IsAny<ConsumeResult<string?, byte[]?>>()))
            .ThrowsAsync(new InvalidOperationException("Local: Erroneous state"));
        using var worker = CreateWorker(factory.Object, pipeline.Object);

        await worker.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => second.Invocations.Any(i => i.Method.Name == nameof(IConsumer<string, byte[]>.Subscribe)));

        Assert.False(worker.ExecuteTask!.IsCompleted);
        await worker.StopAsync(CancellationToken.None);
        Assert.Contains(_logger.Collector.GetSnapshot(), r => r.Level == LogLevel.Critical && r.Exception is InvalidOperationException);
    }

    [Fact]
    public async Task Worker_DeadLetterTopicCreationFails_RetriesBeforeConsuming()
    {
        _deadLetterTopic
            .SetupSequence(d => d.EnsureTopicExistsAsync(It.IsAny<CancellationToken>()))
            .ThrowsAsync(new KafkaException(ErrorCode.Local_Transport))
            .ThrowsAsync(new KafkaException(ErrorCode.Local_Transport))
            .Returns(Task.CompletedTask);
        var consumer = IdleConsumer();
        var factory = FactoryReturning(consumer.Object);
        using var worker = CreateWorker(factory.Object, Mock.Of<IMessageHandlingPipeline>());

        await worker.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => consumer.Invocations.Any(i => i.Method.Name == nameof(IConsumer<string, byte[]>.Subscribe)));
        await worker.StopAsync(CancellationToken.None);

        _deadLetterTopic.Verify(d => d.EnsureTopicExistsAsync(It.IsAny<CancellationToken>()), Times.Exactly(3));
    }

    [Fact]
    public void OnPartitionsRevoked_PendingOffsets_AreCommittedForRevokedPartitions()
    {
        var consumer = new Mock<IConsumer<string?, byte[]?>>();
        var committer = new Mock<IOffsetCommitter>();
        using var worker = CreateWorker(Mock.Of<IKafkaConsumerFactory>(), Mock.Of<IMessageHandlingPipeline>(), committer.Object);
        var revoked = new List<TopicPartitionOffset> { new("messages", 1, 10) };

        worker.OnPartitionsRevoked(consumer.Object, revoked);

        committer.Verify(c => c.CommitPending(consumer.Object, It.Is<IEnumerable<TopicPartition>>(p => p.Single().Partition.Value == 1)));
    }

    private MessageConsumerWorker CreateWorker(IKafkaConsumerFactory factory, IMessageHandlingPipeline pipeline, IOffsetCommitter? committer = null)
    {
        var processing = ProcessingOptions();
        return new MessageConsumerWorker(
            factory,
            pipeline,
            committer ?? new OffsetCommitter(_metrics, NullLogger<OffsetCommitter>.Instance),
            _deadLetterTopic.Object,
            new ExponentialBackoffCalculator(processing),
            _metrics,
            MsOptions.Create(new KafkaConsumerOptions { BootstrapServers = "127.0.0.1:1", Topic = "messages", GroupId = "test-group", PollTimeoutMs = 50 }),
            processing,
            TimeProvider.System,
            _logger);
    }

    private MessageHandlingPipeline CreateRealPipeline(IServiceProvider provider)
    {
        var processing = ProcessingOptions();
        return new MessageHandlingPipeline(
            provider.GetRequiredService<IServiceScopeFactory>(),
            Mock.Of<IDeadLetterPublisher>(),
            new OffsetCommitter(_metrics, NullLogger<OffsetCommitter>.Instance),
            new FailureClassifier(),
            new ExponentialBackoffCalculator(processing),
            _metrics,
            processing,
            NullLogger<MessageHandlingPipeline>.Instance);
    }

    private static Microsoft.Extensions.Options.IOptions<ProcessingOptions> ProcessingOptions() =>
        MsOptions.Create(new ProcessingOptions
        {
            RetryInitialDelayMs = 10,
            RetryMaxDelayMs = 100,
            RetryJitterFactor = 0,
            HeartbeatIntervalSeconds = 1,
            ConsumerRecreateDelayMs = 100,
        });

    /// <summary>A single-partition consumer whose position moves forward on Consume and back on Seek, like Kafka's.</summary>
    private static Mock<IConsumer<string?, byte[]?>> CreatePartitionConsumer(ConsumeResult<string?, byte[]?>[] partitionLog, out ConcurrentQueue<long> commits)
    {
        var committed = new ConcurrentQueue<long>();
        var position = 0;
        var gate = new Lock();
        var consumer = new Mock<IConsumer<string?, byte[]?>>();
        consumer
            .Setup(c => c.Consume(It.IsAny<TimeSpan>()))
            .Returns(() =>
            {
                lock (gate)
                {
                    if (position < partitionLog.Length)
                    {
                        return partitionLog[position++];
                    }
                }

                Thread.Sleep(5);
                return null!;
            });
        consumer
            .Setup(c => c.Seek(It.IsAny<TopicPartitionOffset>()))
            .Callback<TopicPartitionOffset>(target =>
            {
                lock (gate)
                {
                    position = (int)target.Offset.Value;
                }
            });
        consumer
            .Setup(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()))
            .Callback<IEnumerable<TopicPartitionOffset>>(offsets =>
            {
                foreach (var offset in offsets)
                {
                    committed.Enqueue(offset.Offset.Value);
                }
            });
        SetupHeartbeatQueries(consumer);
        commits = committed;
        return consumer;
    }

    private static Mock<IConsumer<string?, byte[]?>> IdleConsumer()
    {
        var consumer = new Mock<IConsumer<string?, byte[]?>>();
        consumer.Setup(c => c.Consume(It.IsAny<TimeSpan>())).Returns(() =>
        {
            Thread.Sleep(5);
            return null!;
        });
        SetupHeartbeatQueries(consumer);
        return consumer;
    }

    private static void SetupHeartbeatQueries(Mock<IConsumer<string?, byte[]?>> consumer)
    {
        consumer.Setup(c => c.Assignment).Returns([new TopicPartition("messages", 0)]);
        consumer.Setup(c => c.Committed(It.IsAny<IEnumerable<TopicPartition>>(), It.IsAny<TimeSpan>())).Returns([]);
        consumer.Setup(c => c.GetWatermarkOffsets(It.IsAny<TopicPartition>())).Returns(new WatermarkOffsets(new Offset(0), new Offset(3)));
    }

    private static Mock<IKafkaConsumerFactory> FactoryReturning(IConsumer<string?, byte[]?> consumer)
    {
        var factory = new Mock<IKafkaConsumerFactory>();
        factory.Setup(f => f.Create(It.IsAny<IConsumerEventsObserver>())).Returns(consumer);
        return factory;
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + Timeout;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException("The expected condition was not reached in time.");
            }

            await Task.Delay(20);
        }
    }
}
