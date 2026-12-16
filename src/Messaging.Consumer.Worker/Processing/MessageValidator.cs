using Messaging.Contracts;

namespace Messaging.Consumer.Worker.Processing;

public interface IMessageValidator
{
    /// <summary>Returns the validation errors; an empty list means the message can be stored.</summary>
    IReadOnlyList<string> Validate(MessagePublishedEvent message);
}

/// <summary>Validates deserialized messages before they are stored; the consumer does not trust the producer.</summary>
public sealed class MessageValidator : IMessageValidator
{
    public IReadOnlyList<string> Validate(MessagePublishedEvent message)
    {
        ArgumentNullException.ThrowIfNull(message);

        var errors = new List<string>();

        if (message.MessageId == Guid.Empty)
        {
            errors.Add("messageId is missing or empty.");
        }

        if (string.IsNullOrWhiteSpace(message.Content))
        {
            errors.Add("content is missing or blank.");
        }
        else if (message.Content.Length > MessageContractLimits.MaxContentLength)
        {
            errors.Add($"content is {message.Content.Length} characters long; the maximum is {MessageContractLimits.MaxContentLength}.");
        }

        if (string.IsNullOrWhiteSpace(message.Sender))
        {
            errors.Add("sender is missing or blank.");
        }
        else if (message.Sender.Length > MessageContractLimits.MaxSenderLength)
        {
            errors.Add($"sender is {message.Sender.Length} characters long; the maximum is {MessageContractLimits.MaxSenderLength}.");
        }

        if (message.CreatedAtUtc == default)
        {
            errors.Add("createdAtUtc is missing.");
        }

        if (message.SchemaVersion != MessagePublishedEvent.CurrentSchemaVersion)
        {
            errors.Add($"schemaVersion {message.SchemaVersion} is not supported (expected {MessagePublishedEvent.CurrentSchemaVersion}).");
        }

        return errors;
    }
}
