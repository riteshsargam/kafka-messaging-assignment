using System.Text.Json;
using Messaging.Consumer.Worker.Persistence;
using Messaging.Contracts;

namespace Messaging.Consumer.Worker.Processing;

public interface IMessageProcessor
{
    /// <summary>Deserializes, validates and stores one message.</summary>
    /// <returns><see cref="ProcessingStatus.Invalid"/> for messages that can never be stored.</returns>
    /// <remarks>Database failures are not caught: the caller retries the message and does not commit its offset.</remarks>
    Task<ProcessingResult> ProcessAsync(ConsumedMessage message, CancellationToken cancellationToken);
}

/// <summary>Turns a raw Kafka record into a row of <c>dbo.Messages</c>.</summary>
public sealed class MessageProcessor(
    IMessageRepository repository,
    IMessageValidator validator,
    TimeProvider timeProvider,
    ILogger<MessageProcessor> logger) : IMessageProcessor
{
    public async Task<ProcessingResult> ProcessAsync(ConsumedMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        if (message.Value is null || message.Value.Length == 0)
        {
            return ProcessingResult.Invalid("The message value is null or empty.");
        }

        MessagePublishedEvent? published;
        try
        {
            published = MessageSerializer.Deserialize(message.Value);
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException or ArgumentException)
        {
            return ProcessingResult.Invalid($"The message value is not valid JSON for the message contract: {ex.Message}");
        }

        if (published is null)
        {
            return ProcessingResult.Invalid("The message value is the JSON literal null.");
        }

        var errors = validator.Validate(published);
        if (errors.Count > 0)
        {
            return ProcessingResult.Invalid(
                $"The message failed validation: {string.Join(" ", errors)}",
                published.MessageId == Guid.Empty ? null : published.MessageId);
        }

        var entity = new MessageEntity
        {
            MessageId = published.MessageId,
            Content = published.Content,
            Sender = published.Sender,
            CorrelationId = NormalizeCorrelationId(message),
            KafkaTopic = message.Topic,
            KafkaPartition = message.Partition,
            KafkaOffset = message.Offset,
            CreatedAtUtc = published.CreatedAtUtc.UtcDateTime,
            ConsumedAtUtc = timeProvider.GetUtcNow().UtcDateTime,
        };

        var saveResult = await repository.AddAsync(entity, cancellationToken);
        return saveResult == SaveResult.Inserted
            ? ProcessingResult.Stored(published.MessageId)
            : ProcessingResult.Duplicate(published.MessageId);
    }

    private string? NormalizeCorrelationId(ConsumedMessage message)
    {
        var correlationId = message.CorrelationId;
        if (string.IsNullOrWhiteSpace(correlationId))
        {
            return null;
        }

        if (correlationId.Length <= MessageContractLimits.MaxCorrelationIdLength)
        {
            return correlationId;
        }

        logger.LogWarning(
            "Ignoring the correlation ID of the message at {KafkaPosition}: it is {CorrelationIdLength} characters long (maximum {MaxCorrelationIdLength})",
            message.Position,
            correlationId.Length,
            MessageContractLimits.MaxCorrelationIdLength);
        return null;
    }
}
