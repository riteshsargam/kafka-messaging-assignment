using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Messaging.Consumer.Worker.Options;
using Messaging.Consumer.Worker.Processing;
using Microsoft.Extensions.Options;

namespace Messaging.Consumer.Worker.Kafka;

/// <summary>Headers added to dead-lettered messages.</summary>
public static class DeadLetterHeaderNames
{
    public const string Reason = "dlt-reason";
    public const string ExceptionType = "dlt-exception-type";
    public const string OriginalTopic = "dlt-original-topic";
    public const string OriginalPartition = "dlt-original-partition";
    public const string OriginalOffset = "dlt-original-offset";
    public const string OriginalTimestampUtc = "dlt-original-timestamp-utc";
    public const string ConsumerGroup = "dlt-consumer-group";
    public const string FailedAtUtc = "dlt-failed-at-utc";
}

public interface IDeadLetterPublisher
{
    /// <summary>Publishes the original key, value and headers plus the failure details to the dead-letter topic.</summary>
    /// <exception cref="KafkaException">The dead-letter topic could not be written; the caller must retry and must not commit.</exception>
    Task PublishAsync(ConsumedMessage message, string reason, Exception? exception, CancellationToken cancellationToken);
}

/// <summary>
/// Keeps the original payload byte-for-byte, so a fixed consumer can replay dead-lettered messages later.
/// </summary>
public sealed class KafkaDeadLetterPublisher : IDeadLetterPublisher, IDisposable
{
    private const int MaxReasonLength = 2000;

    private readonly IProducer<string?, byte[]?> _producer;
    private readonly IDeadLetterTopicInitializer _topicInitializer;
    private readonly KafkaConsumerOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<KafkaDeadLetterPublisher> _logger;

    public KafkaDeadLetterPublisher(
        IProducer<string?, byte[]?> producer,
        IDeadLetterTopicInitializer topicInitializer,
        IOptions<KafkaConsumerOptions> options,
        TimeProvider timeProvider,
        ILogger<KafkaDeadLetterPublisher> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        _producer = producer;
        _topicInitializer = topicInitializer;
        _options = options.Value;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    public async Task PublishAsync(ConsumedMessage message, string reason, Exception? exception, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);

        var headers = new Headers();
        foreach (var (key, value) in message.Headers)
        {
            headers.Add(key, value);
        }

        headers.Add(DeadLetterHeaderNames.Reason, Utf8(reason.Length <= MaxReasonLength ? reason : reason[..MaxReasonLength]));
        if (exception is not null)
        {
            headers.Add(DeadLetterHeaderNames.ExceptionType, Utf8(exception.GetType().FullName ?? exception.GetType().Name));
        }

        headers.Add(DeadLetterHeaderNames.OriginalTopic, Utf8(message.Topic));
        headers.Add(DeadLetterHeaderNames.OriginalPartition, Utf8(message.Partition.ToString(CultureInfo.InvariantCulture)));
        headers.Add(DeadLetterHeaderNames.OriginalOffset, Utf8(message.Offset.ToString(CultureInfo.InvariantCulture)));
        headers.Add(DeadLetterHeaderNames.OriginalTimestampUtc, Utf8(message.TimestampUtc.ToString("O", CultureInfo.InvariantCulture)));
        headers.Add(DeadLetterHeaderNames.ConsumerGroup, Utf8(_options.GroupId));
        headers.Add(DeadLetterHeaderNames.FailedAtUtc, Utf8(_timeProvider.GetUtcNow().ToString("O", CultureInfo.InvariantCulture)));

        DeliveryResult<string?, byte[]?> delivery;
        try
        {
            delivery = await _producer.ProduceAsync(
                _options.DeadLetter.Topic,
                new Message<string?, byte[]?> { Key = message.Key, Value = message.Value, Headers = headers },
                cancellationToken);
        }
        catch (ProduceException<string?, byte[]?>)
        {
            // The topic may be gone (broker recreated); verifying it is cheap and idempotent, so the caller's retry can succeed.
            await TryRecreateTopicAsync(cancellationToken);
            throw;
        }

        _logger.LogWarning(
            "Moved the message at {KafkaPosition} to dead-letter topic {DeadLetterTopic} partition {DeadLetterPartition} at offset {DeadLetterOffset}. Reason: {DeadLetterReason}",
            message.Position,
            delivery.Topic,
            delivery.Partition.Value,
            delivery.Offset.Value,
            reason);
    }

    public void Dispose() => _producer.Flush(TimeSpan.FromMilliseconds(_options.DeadLetter.MessageTimeoutMs));

    private async Task TryRecreateTopicAsync(CancellationToken cancellationToken)
    {
        try
        {
            await _topicInitializer.EnsureTopicExistsAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogDebug(ex, "Could not verify the dead-letter topic {DeadLetterTopic} after a failed publish", _options.DeadLetter.Topic);
        }
    }

    private static byte[] Utf8(string value) => Encoding.UTF8.GetBytes(value);
}
