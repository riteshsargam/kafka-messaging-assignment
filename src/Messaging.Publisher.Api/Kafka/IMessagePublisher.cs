using Messaging.Contracts;

namespace Messaging.Publisher.Api.Kafka;

/// <summary>Where Kafka stored a published message.</summary>
public sealed record PublishResult(Guid MessageId, string Topic, int Partition, long Offset);

/// <summary>Publishes messages to the message broker.</summary>
public interface IMessagePublisher
{
    /// <summary>Publishes the message and waits for the broker acknowledgement.</summary>
    /// <exception cref="MessagePublishException">Kafka is unavailable or did not acknowledge the message in time.</exception>
    /// <exception cref="MessageTooLargeException">The serialized message exceeds the configured maximum size.</exception>
    Task<PublishResult> PublishAsync(MessagePublishedEvent message, string correlationId, CancellationToken cancellationToken);
}
