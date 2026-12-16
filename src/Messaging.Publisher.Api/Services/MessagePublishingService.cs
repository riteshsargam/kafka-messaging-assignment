using Messaging.Contracts;
using Messaging.Publisher.Api.Idempotency;
using Messaging.Publisher.Api.Kafka;
using Messaging.Publisher.Api.Options;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.Api.Services;

/// <summary>A validated request to publish a message.</summary>
public sealed record PublishMessageCommand(string Content, string Sender, string CorrelationId, string? IdempotencyKey = null);

/// <summary>The publish result; <see cref="IsReplay"/> is true when an earlier result was returned for a repeated idempotency key.</summary>
public sealed record PublishOutcome(PublishResult Result, bool IsReplay);

public interface IMessagePublishingService
{
    Task<PublishOutcome> PublishAsync(PublishMessageCommand command, CancellationToken cancellationToken);
}

/// <summary>Turns a validated request into a <see cref="MessagePublishedEvent"/> and publishes it.</summary>
public sealed class MessagePublishingService(
    IMessagePublisher publisher,
    IIdempotencyStore idempotencyStore,
    IOptions<IdempotencyOptions> idempotencyOptions,
    TimeProvider timeProvider,
    ILogger<MessagePublishingService> logger) : IMessagePublishingService
{
    public async Task<PublishOutcome> PublishAsync(PublishMessageCommand command, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(command);

        if (command.IdempotencyKey is null || !idempotencyOptions.Value.Enabled)
        {
            var result = await PublishNewMessageAsync(command with { IdempotencyKey = null }, cancellationToken);
            return new PublishOutcome(result, IsReplay: false);
        }

        var fingerprint = RequestFingerprint.Compute(command.Sender, command.Content);
        var outcome = await idempotencyStore.GetOrPublishAsync(
            command.IdempotencyKey,
            fingerprint,
            token => PublishNewMessageAsync(command, token),
            cancellationToken);

        if (outcome.IsReplay)
        {
            logger.LogInformation(
                "Idempotency key {IdempotencyKey} was used before; returning the original result for message {MessageId} without publishing again",
                command.IdempotencyKey,
                outcome.Result.MessageId);
        }

        return outcome;
    }

    private Task<PublishResult> PublishNewMessageAsync(PublishMessageCommand command, CancellationToken cancellationToken)
    {
        var message = new MessagePublishedEvent
        {
            // With an idempotency key the ID is derived from it, so every retry of the request carries the same ID.
            MessageId = command.IdempotencyKey is null
                ? Guid.NewGuid()
                : DeterministicMessageId.FromIdempotencyKey(command.Sender, command.IdempotencyKey),
            Content = command.Content,
            Sender = command.Sender,
            CreatedAtUtc = timeProvider.GetUtcNow(),
            SchemaVersion = MessagePublishedEvent.CurrentSchemaVersion,
        };

        return publisher.PublishAsync(message, command.CorrelationId, cancellationToken);
    }
}
