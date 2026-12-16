namespace Messaging.Publisher.Api.Models;

/// <summary>Returned with 202 Accepted once Kafka has acknowledged the message.</summary>
/// <param name="MessageId">Unique ID of the message; the consumer stores it in <c>dbo.Messages.MessageId</c>.</param>
/// <param name="Topic">Kafka topic the message was written to.</param>
/// <param name="Partition">Partition chosen from the message key (the sender).</param>
/// <param name="Offset">Position of the message within the partition.</param>
/// <param name="Status">Always <c>Published</c>.</param>
public sealed record PublishMessageResponse(Guid MessageId, string Topic, int Partition, long Offset, string Status);
