using System.Text;
using Confluent.Kafka;
using Messaging.Consumer.Worker.Processing;
using Messaging.Contracts;

namespace Messaging.Consumer.UnitTests.Infrastructure;

/// <summary>Builders for messages and Kafka records used across the consumer tests.</summary>
internal static class TestRecords
{
    public const string Topic = "messages";

    public static readonly DateTimeOffset CreatedAt = new(2026, 12, 16, 6, 40, 0, TimeSpan.Zero);

    public static MessagePublishedEvent ValidEvent(Guid? messageId = null, string content = "Order 1234 has been placed", string sender = "order-service") => new()
    {
        MessageId = messageId ?? Guid.NewGuid(),
        Content = content,
        Sender = sender,
        CreatedAtUtc = CreatedAt,
    };

    public static byte[] Json(MessagePublishedEvent message) => Encoding.UTF8.GetBytes(MessageSerializer.Serialize(message));

    public static byte[] Utf8(string text) => Encoding.UTF8.GetBytes(text);

    public static ConsumeResult<string?, byte[]?> Result(byte[]? value, long offset = 42, int partition = 1, string? correlationId = "corr-1", string? key = "order-service")
    {
        var headers = new Headers();
        if (correlationId is not null)
        {
            headers.Add(MessageHeaderNames.CorrelationId, Encoding.UTF8.GetBytes(correlationId));
        }

        return new ConsumeResult<string?, byte[]?>
        {
            Topic = Topic,
            Partition = new Partition(partition),
            Offset = new Offset(offset),
            Message = new Message<string?, byte[]?>
            {
                Key = key,
                Value = value,
                Headers = headers,
                Timestamp = new Timestamp(new DateTime(2026, 12, 16, 6, 40, 1, DateTimeKind.Utc)),
            },
        };
    }

    public static ConsumedMessage Consumed(byte[]? value, long offset = 42, string? correlationId = "corr-1") =>
        new(Topic, 1, offset, "order-service", value, correlationId, new DateTime(2026, 12, 16, 6, 40, 1, DateTimeKind.Utc), []);
}
