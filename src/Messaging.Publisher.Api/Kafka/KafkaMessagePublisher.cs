using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Messaging.Contracts;
using Messaging.Publisher.Api.Options;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.Api.Kafka;

/// <summary>
/// Publishes messages with the shared, thread-safe Kafka producer and waits for the delivery report,
/// so the API only answers 202 once the broker has stored the message.
/// </summary>
public sealed class KafkaMessagePublisher : IMessagePublisher, IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly KafkaOptions _options;
    private readonly ILogger<KafkaMessagePublisher> _logger;

    public KafkaMessagePublisher(IProducer<string, string> producer, IOptions<KafkaOptions> options, ILogger<KafkaMessagePublisher> logger)
    {
        _producer = producer;
        _options = options.Value;
        _logger = logger;
    }

    public async Task<PublishResult> PublishAsync(MessagePublishedEvent message, string correlationId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);

        var topic = _options.Topic.Name;
        var payload = MessageSerializer.Serialize(message);
        var payloadBytes = Encoding.UTF8.GetByteCount(payload);
        if (payloadBytes > _options.Producer.MessageMaxBytes)
        {
            throw new MessageTooLargeException(payloadBytes, _options.Producer.MessageMaxBytes);
        }

        // The sender is the key: messages from one sender always go to the same partition, which preserves their order.
        var kafkaMessage = new Message<string, string>
        {
            Key = message.Sender,
            Value = payload,
            Headers = new Headers
            {
                { MessageHeaderNames.CorrelationId, Encoding.UTF8.GetBytes(correlationId) },
                { MessageHeaderNames.MessageId, Encoding.UTF8.GetBytes(message.MessageId.ToString()) },
                { MessageHeaderNames.ContentType, Encoding.UTF8.GetBytes(MessageSerializer.ContentType) },
                { MessageHeaderNames.SchemaVersion, Encoding.UTF8.GetBytes(message.SchemaVersion.ToString(CultureInfo.InvariantCulture)) },
            },
        };

        try
        {
            var delivery = await _producer.ProduceAsync(topic, kafkaMessage, cancellationToken);

            _logger.LogInformation(
                "Published message {MessageId} to {KafkaTopic} partition {KafkaPartition} at offset {KafkaOffset} (key {MessageKey}, {PayloadBytes} bytes, {PersistenceStatus})",
                message.MessageId,
                delivery.Topic,
                delivery.Partition.Value,
                delivery.Offset.Value,
                message.Sender,
                payloadBytes,
                delivery.Status);

            return new PublishResult(message.MessageId, delivery.Topic, delivery.Partition.Value, delivery.Offset.Value);
        }
        catch (ProduceException<string, string> ex) when (ex.Error.Code == ErrorCode.MsgSizeTooLarge)
        {
            _logger.LogWarning("Kafka rejected message {MessageId} as too large ({PayloadBytes} bytes)", message.MessageId, payloadBytes);
            throw new MessageTooLargeException(payloadBytes, _options.Producer.MessageMaxBytes);
        }
        catch (KafkaException ex)
        {
            _logger.LogError(
                ex,
                "Failed to publish message {MessageId} to {KafkaTopic}: {KafkaError} ({KafkaErrorCode})",
                message.MessageId,
                topic,
                ex.Error.Reason,
                ex.Error.Code);

            throw new MessagePublishException($"Kafka did not acknowledge message {message.MessageId}: {ex.Error.Reason}", ex, ex.Error.Code);
        }
    }

    public void Dispose()
    {
        // Runs when the application stops, before the container disposes the producer.
        var undelivered = _producer.Flush(TimeSpan.FromMilliseconds(_options.Producer.FlushTimeoutMs));
        if (undelivered > 0)
        {
            _logger.LogWarning("{UndeliveredMessages} message(s) were still undelivered when the publisher stopped", undelivered);
        }
    }
}
