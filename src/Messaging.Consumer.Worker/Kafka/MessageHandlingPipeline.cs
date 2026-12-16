using Confluent.Kafka;
using Messaging.Consumer.Worker.Options;
using Messaging.Consumer.Worker.Processing;
using Messaging.Consumer.Worker.Resilience;
using Messaging.Consumer.Worker.Workers;
using Microsoft.Extensions.Options;

namespace Messaging.Consumer.Worker.Kafka;

public enum HandleStatus
{
    /// <summary>The message is finished (stored, duplicate or dead-lettered) and its offset was committed.</summary>
    Completed,

    /// <summary>The message failed; its partition was rewound and the caller must wait before polling again.</summary>
    RetryScheduled,
}

public readonly record struct HandleResult(HandleStatus Status, TimeSpan RetryDelay)
{
    public static HandleResult Completed => new(HandleStatus.Completed, TimeSpan.Zero);

    public static HandleResult RetryAfter(TimeSpan delay) => new(HandleStatus.RetryScheduled, delay);
}

public interface IMessageHandlingPipeline
{
    /// <summary>Processes one record and commits its offset only when the message is finished.</summary>
    Task<HandleResult> HandleAsync(IConsumer<string?, byte[]?> consumer, ConsumeResult<string?, byte[]?> result);

    /// <summary>Clears retry state; called whenever a new consumer is created.</summary>
    void Reset();
}

/// <summary>
/// Offset rules:
/// <list type="bullet">
/// <item>Stored or duplicate: commit.</item>
/// <item>Invalid or permanent failure: publish to the dead-letter topic, then commit (only if the publish succeeded).</item>
/// <item>Transient failure (database or Kafka down): do not commit; rewind the partition with <c>Seek</c> so the same
/// message is consumed again after an exponential backoff. Later messages of that partition are never processed or
/// committed first, so a failed message cannot be skipped.</item>
/// <item>Unexpected failure: retry a limited number of times, then dead-letter.</item>
/// </list>
/// The caller keeps polling between retries, so the consumer stays in its group during long outages.
/// </summary>
public sealed class MessageHandlingPipeline(
    IServiceScopeFactory scopeFactory,
    IDeadLetterPublisher deadLetterPublisher,
    IOffsetCommitter offsetCommitter,
    IFailureClassifier failureClassifier,
    IRetryDelayCalculator retryDelayCalculator,
    ConsumerMetrics metrics,
    IOptions<ProcessingOptions> processingOptions,
    ILogger<MessageHandlingPipeline> logger) : IMessageHandlingPipeline
{
    // Only used from the consume-loop thread.
    private readonly Dictionary<(string Topic, int Partition, long Offset), int> _unexpectedFailureAttempts = [];
    private int _consecutiveRetries;

    public async Task<HandleResult> HandleAsync(IConsumer<string?, byte[]?> consumer, ConsumeResult<string?, byte[]?> result)
    {
        ArgumentNullException.ThrowIfNull(consumer);
        ArgumentNullException.ThrowIfNull(result);

        var message = ConsumedMessageMapper.Map(result);
        using var recordScope = logger.BeginScope(new Dictionary<string, object?>
        {
            ["KafkaTopic"] = message.Topic,
            ["KafkaPartition"] = message.Partition,
            ["KafkaOffset"] = message.Offset,
            ["CorrelationId"] = message.CorrelationId,
        });

        ProcessingResult processing;
        try
        {
            processing = await ProcessInScopeAsync(message);
        }
        catch (Exception ex)
        {
            return await HandleFailureAsync(consumer, result, message, ex);
        }

        using var messageScope = logger.BeginScope(new Dictionary<string, object?> { ["MessageId"] = processing.MessageId });
        switch (processing.Status)
        {
            case ProcessingStatus.Stored:
                metrics.RecordStored();
                logger.LogInformation("Stored message {MessageId} from {KafkaPosition}", processing.MessageId, message.Position);
                break;

            case ProcessingStatus.Duplicate:
                metrics.RecordDuplicate();
                logger.LogWarning("Message {MessageId} from {KafkaPosition} is already stored; duplicate skipped", processing.MessageId, message.Position);
                break;

            default:
                logger.LogWarning("Message at {KafkaPosition} is invalid: {InvalidReason}", message.Position, processing.Reason);
                return await DeadLetterAndCommitAsync(consumer, result, message, processing.Reason ?? "Invalid message.", exception: null);
        }

        Complete(consumer, result);
        return HandleResult.Completed;
    }

    public void Reset()
    {
        _unexpectedFailureAttempts.Clear();
        _consecutiveRetries = 0;
    }

    private async Task<ProcessingResult> ProcessInScopeAsync(ConsumedMessage message)
    {
        // One DI scope (and DbContext) per message.
        await using var scope = scopeFactory.CreateAsyncScope();
        var processor = scope.ServiceProvider.GetRequiredService<IMessageProcessor>();

        // A message that has been consumed is always finished; shutdown only stops polling for new messages.
        return await processor.ProcessAsync(message, CancellationToken.None);
    }

    private async Task<HandleResult> HandleFailureAsync(
        IConsumer<string?, byte[]?> consumer,
        ConsumeResult<string?, byte[]?> result,
        ConsumedMessage message,
        Exception exception)
    {
        switch (failureClassifier.Classify(exception))
        {
            case FailureKind.Permanent:
                logger.LogError(exception, "The message at {KafkaPosition} can never be stored", message.Position);
                return await DeadLetterAndCommitAsync(consumer, result, message, $"Permanent processing failure: {exception.Message}", exception);

            case FailureKind.Unknown:
            {
                metrics.RecordUnexpectedFailure();
                var key = (message.Topic, message.Partition, message.Offset);
                var attempt = _unexpectedFailureAttempts.GetValueOrDefault(key) + 1;
                _unexpectedFailureAttempts[key] = attempt;

                var maxAttempts = processingOptions.Value.MaxAttemptsForUnexpectedErrors;
                if (attempt >= maxAttempts)
                {
                    logger.LogError(exception, "Unexpected error processing the message at {KafkaPosition}; giving up after {Attempts} attempt(s)", message.Position, attempt);
                    return await DeadLetterAndCommitAsync(
                        consumer,
                        result,
                        message,
                        $"Processing failed {attempt} time(s) with an unexpected error: {exception.Message}",
                        exception);
                }

                var delay = RewindForRetry(consumer, result);
                logger.LogError(
                    exception,
                    "Unexpected error processing the message at {KafkaPosition} (attempt {Attempt} of {MaxAttempts}); offset not committed, retrying in {RetryDelayMs} ms",
                    message.Position,
                    attempt,
                    maxAttempts,
                    (long)delay.TotalMilliseconds);
                return HandleResult.RetryAfter(delay);
            }

            default:
            {
                metrics.RecordTransientFailure();
                var delay = RewindForRetry(consumer, result);

                // Log the full exception on the first failure and periodically afterwards, to keep long outages readable.
                if (_consecutiveRetries == 1 || _consecutiveRetries % 10 == 0)
                {
                    logger.LogWarning(
                        exception,
                        "Transient failure processing the message at {KafkaPosition}; offset not committed, retrying in {RetryDelayMs} ms (consecutive retries: {ConsecutiveRetries})",
                        message.Position,
                        (long)delay.TotalMilliseconds,
                        _consecutiveRetries);
                }
                else
                {
                    logger.LogWarning(
                        "Transient failure processing the message at {KafkaPosition}: {Error}; offset not committed, retrying in {RetryDelayMs} ms (consecutive retries: {ConsecutiveRetries})",
                        message.Position,
                        exception.Message,
                        (long)delay.TotalMilliseconds,
                        _consecutiveRetries);
                }

                return HandleResult.RetryAfter(delay);
            }
        }
    }

    private async Task<HandleResult> DeadLetterAndCommitAsync(
        IConsumer<string?, byte[]?> consumer,
        ConsumeResult<string?, byte[]?> result,
        ConsumedMessage message,
        string reason,
        Exception? exception)
    {
        try
        {
            await deadLetterPublisher.PublishAsync(message, reason, exception, CancellationToken.None);
        }
        catch (Exception ex)
        {
            metrics.RecordTransientFailure();
            var delay = RewindForRetry(consumer, result);
            logger.LogError(
                ex,
                "Could not move the message at {KafkaPosition} to the dead-letter topic; offset not committed, retrying in {RetryDelayMs} ms",
                message.Position,
                (long)delay.TotalMilliseconds);
            return HandleResult.RetryAfter(delay);
        }

        metrics.RecordDeadLettered();
        Complete(consumer, result);
        return HandleResult.Completed;
    }

    private TimeSpan RewindForRetry(IConsumer<string?, byte[]?> consumer, ConsumeResult<string?, byte[]?> result)
    {
        _consecutiveRetries++;

        // Not committing is not enough: the consumer's position has already moved past this message.
        // Seeking back makes the same message the next one returned for its partition.
        consumer.Seek(result.TopicPartitionOffset);
        return retryDelayCalculator.GetDelay(_consecutiveRetries);
    }

    private void Complete(IConsumer<string?, byte[]?> consumer, ConsumeResult<string?, byte[]?> result)
    {
        offsetCommitter.Commit(consumer, result);
        _unexpectedFailureAttempts.Remove((result.Topic, result.Partition.Value, result.Offset.Value));
        _consecutiveRetries = 0;
    }
}
