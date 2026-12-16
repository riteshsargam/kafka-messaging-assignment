using System.Globalization;
using Confluent.Kafka;
using Messaging.Consumer.Worker.Kafka;
using Messaging.Consumer.Worker.Options;
using Messaging.Consumer.Worker.Resilience;
using Microsoft.Extensions.Options;

namespace Messaging.Consumer.Worker.Workers;

/// <summary>
/// Owns the Kafka consumer: subscribes, polls, hands each record to the pipeline, logs rebalances and a periodic
/// heartbeat (with consumer lag), recreates the consumer after fatal errors and leaves the group cleanly on shutdown.
/// </summary>
public sealed class MessageConsumerWorker(
    IKafkaConsumerFactory consumerFactory,
    IMessageHandlingPipeline pipeline,
    IOffsetCommitter offsetCommitter,
    IDeadLetterTopicInitializer deadLetterTopicInitializer,
    IRetryDelayCalculator retryDelayCalculator,
    ConsumerMetrics metrics,
    IOptions<KafkaConsumerOptions> kafkaOptions,
    IOptions<ProcessingOptions> processingOptions,
    TimeProvider timeProvider,
    ILogger<MessageConsumerWorker> logger) : BackgroundService, IConsumerEventsObserver
{
    private static readonly TimeSpan MissingTopicWarningInterval = TimeSpan.FromSeconds(30);

    private readonly KafkaConsumerOptions _kafka = kafkaOptions.Value;
    private readonly ProcessingOptions _processing = processingOptions.Value;
    private volatile bool _fatalErrorRaised;
    private DateTimeOffset _lastMissingTopicWarning = DateTimeOffset.MinValue;

    public void OnPartitionsAssigned(IConsumer<string?, byte[]?> consumer, IReadOnlyCollection<TopicPartition> partitions)
    {
        ArgumentNullException.ThrowIfNull(partitions);
        logger.LogInformation("Partitions assigned: {Partitions}", Describe(partitions.Select(p => (p.Topic, p.Partition.Value))));
    }

    public void OnPartitionsRevoked(IConsumer<string?, byte[]?> consumer, IReadOnlyCollection<TopicPartitionOffset> partitions)
    {
        ArgumentNullException.ThrowIfNull(partitions);
        logger.LogInformation("Partitions revoked: {Partitions}", Describe(partitions.Select(p => (p.Topic, p.Partition.Value))));

        // Every finished message is committed straight away; only offsets whose commit failed are still pending.
        offsetCommitter.CommitPending(consumer, partitions.Select(p => p.TopicPartition));
    }

    public void OnPartitionsLost(IConsumer<string?, byte[]?> consumer, IReadOnlyCollection<TopicPartitionOffset> partitions)
    {
        ArgumentNullException.ThrowIfNull(partitions);
        logger.LogWarning(
            "Partitions lost (the group moved on without this consumer): {Partitions}; their uncommitted messages will be redelivered",
            Describe(partitions.Select(p => (p.Topic, p.Partition.Value))));
        offsetCommitter.DiscardPending(partitions.Select(p => p.TopicPartition));
    }

    public void OnError(Error error)
    {
        ArgumentNullException.ThrowIfNull(error);
        if (error.IsFatal)
        {
            _fatalErrorRaised = true;
            logger.LogCritical("Fatal Kafka consumer error: {KafkaError} ({KafkaErrorCode})", error.Reason, error.Code);
        }
        else
        {
            logger.LogWarning("Kafka consumer error: {KafkaError} ({KafkaErrorCode}); the client keeps reconnecting", error.Reason, error.Code);
        }
    }

    // Consume() blocks, so the loop runs on a thread-pool thread instead of the host's startup path.
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Run(() => RunAsync(stoppingToken), CancellationToken.None);

    private async Task RunAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation(
            "Consumer worker starting: topic {KafkaTopic}, consumer group {GroupId}, auto offset reset {AutoOffsetReset}, dead-letter topic {DeadLetterTopic}",
            _kafka.Topic,
            _kafka.GroupId,
            _kafka.AutoOffsetReset.ToString(),
            _kafka.DeadLetter.Topic);

        if (!await EnsureDeadLetterTopicAsync(stoppingToken))
        {
            return;
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            await RunConsumerSessionAsync(stoppingToken);
            if (stoppingToken.IsCancellationRequested)
            {
                break;
            }

            logger.LogWarning("Recreating the Kafka consumer in {DelayMs} ms", _processing.ConsumerRecreateDelayMs);
            if (!await DelayAsync(TimeSpan.FromMilliseconds(_processing.ConsumerRecreateDelayMs), stoppingToken))
            {
                break;
            }
        }

        logger.LogInformation("Consumer worker stopped ({ConsumerMetrics})", metrics.ToString());
    }

    private async Task RunConsumerSessionAsync(CancellationToken stoppingToken)
    {
        _fatalErrorRaised = false;
        offsetCommitter.Reset();
        pipeline.Reset();

        IConsumer<string?, byte[]?>? consumer = null;
        try
        {
            consumer = consumerFactory.Create(this);
            consumer.Subscribe(_kafka.Topic);
            logger.LogInformation("Subscribed to {KafkaTopic} as consumer group {GroupId}", _kafka.Topic, _kafka.GroupId);
            await ConsumeLoopAsync(consumer, stoppingToken);
        }
        catch (Exception ex)
        {
            // The loop never lets an exception stop the host; the consumer is recreated from the committed offsets.
            logger.LogCritical(ex, "The Kafka consumer failed unexpectedly");
        }
        finally
        {
            if (consumer is not null)
            {
                CloseConsumer(consumer);
            }
        }
    }

    private async Task ConsumeLoopAsync(IConsumer<string?, byte[]?> consumer, CancellationToken stoppingToken)
    {
        var pollTimeout = TimeSpan.FromMilliseconds(_kafka.PollTimeoutMs);
        var heartbeatInterval = TimeSpan.FromSeconds(_processing.HeartbeatIntervalSeconds);
        var nextHeartbeat = timeProvider.GetUtcNow() + heartbeatInterval;

        while (!stoppingToken.IsCancellationRequested)
        {
            if (_fatalErrorRaised)
            {
                logger.LogCritical("A fatal Kafka error occurred; the consumer will be recreated");
                return;
            }

            ConsumeResult<string?, byte[]?>? result;
            try
            {
                result = consumer.Consume(pollTimeout);
            }
            catch (ConsumeException ex)
            {
                if (IsFatalConsumeError(ex))
                {
                    return;
                }

                continue;
            }

            if (timeProvider.GetUtcNow() >= nextHeartbeat)
            {
                LogHeartbeat(consumer);
                nextHeartbeat = timeProvider.GetUtcNow() + heartbeatInterval;
            }

            if (result is null || result.IsPartitionEOF)
            {
                continue;
            }

            var handled = await pipeline.HandleAsync(consumer, result);
            if (handled.Status == HandleStatus.RetryScheduled && !await DelayAsync(handled.RetryDelay, stoppingToken))
            {
                return;
            }
        }
    }

    private bool IsFatalConsumeError(ConsumeException exception)
    {
        var error = exception.Error;
        if (error.IsFatal)
        {
            logger.LogCritical(exception, "Fatal error while consuming: {KafkaError} ({KafkaErrorCode})", error.Reason, error.Code);
            return true;
        }

        if (error.Code is ErrorCode.UnknownTopicOrPart or ErrorCode.Local_UnknownTopic)
        {
            var now = timeProvider.GetUtcNow();
            if (now - _lastMissingTopicWarning >= MissingTopicWarningInterval)
            {
                _lastMissingTopicWarning = now;
                logger.LogWarning("Topic {KafkaTopic} does not exist yet; waiting for it to be created ({KafkaError})", _kafka.Topic, error.Reason);
            }

            return false;
        }

        logger.LogWarning(exception, "Error while consuming: {KafkaError} ({KafkaErrorCode})", error.Reason, error.Code);
        return false;
    }

    private void LogHeartbeat(IConsumer<string?, byte[]?> consumer)
    {
        try
        {
            var assignment = consumer.Assignment;
            var lag = string.Join(", ", DescribeLag(consumer, assignment));
            logger.LogInformation(
                "Consumer heartbeat: {AssignedPartitionCount} assigned partition(s), lag {ConsumerLag}; {ConsumerMetrics}",
                assignment.Count,
                lag.Length == 0 ? "n/a" : lag,
                metrics.ToString());
        }
        catch (KafkaException ex)
        {
            logger.LogDebug(ex, "Could not compute the consumer lag");
        }
    }

    /// <summary>Lag per partition = high watermark − committed offset (what <c>kafka-consumer-groups --describe</c> shows).</summary>
    private static IEnumerable<string> DescribeLag(IConsumer<string?, byte[]?> consumer, List<TopicPartition> assignment)
    {
        if (assignment.Count == 0)
        {
            yield break;
        }

        var timeout = TimeSpan.FromSeconds(5);
        var committed = consumer.Committed(assignment, timeout).ToDictionary(c => c.TopicPartition, c => c.Offset);
        foreach (var partition in assignment)
        {
            var watermarks = consumer.GetWatermarkOffsets(partition);
            if (watermarks.High.IsSpecial)
            {
                watermarks = consumer.QueryWatermarkOffsets(partition, timeout);
            }

            var start = committed.TryGetValue(partition, out var offset) && !offset.IsSpecial ? offset.Value : watermarks.Low.Value;
            var lag = Math.Max(0, watermarks.High.Value - start);
            yield return $"{partition.Topic}[{partition.Partition.Value}]={lag.ToString(CultureInfo.InvariantCulture)}";
        }
    }

    private void CloseConsumer(IConsumer<string?, byte[]?> consumer)
    {
        try
        {
            offsetCommitter.CommitPending(consumer);

            // Close() commits nothing by itself (auto-commit is off); it leaves the group so its partitions
            // are reassigned immediately instead of after the session timeout.
            consumer.Close();
            logger.LogInformation("Kafka consumer closed and left consumer group {GroupId}", _kafka.GroupId);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Error while closing the Kafka consumer");
        }
        finally
        {
            consumer.Dispose();
        }
    }

    private async Task<bool> EnsureDeadLetterTopicAsync(CancellationToken stoppingToken)
    {
        for (var attempt = 1; !stoppingToken.IsCancellationRequested; attempt++)
        {
            try
            {
                await deadLetterTopicInitializer.EnsureTopicExistsAsync(stoppingToken);
                return true;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return false;
            }
            catch (Exception ex)
            {
                var delay = retryDelayCalculator.GetDelay(attempt);
                logger.LogError(
                    attempt == 1 ? ex : null,
                    "Could not create or verify dead-letter topic {DeadLetterTopic} (attempt {Attempt}): {Error}; retrying in {RetryDelayMs} ms",
                    _kafka.DeadLetter.Topic,
                    attempt,
                    ex.Message,
                    (long)delay.TotalMilliseconds);

                if (!await DelayAsync(delay, stoppingToken))
                {
                    return false;
                }
            }
        }

        return false;
    }

    private async Task<bool> DelayAsync(TimeSpan delay, CancellationToken stoppingToken)
    {
        try
        {
            await Task.Delay(delay, timeProvider, stoppingToken);
            return true;
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }

    private static string Describe(IEnumerable<(string Topic, int Partition)> partitions)
    {
        var text = string.Join(", ", partitions.Select(p => $"{p.Topic}[{p.Partition}]"));
        return text.Length == 0 ? "(none)" : text;
    }
}
