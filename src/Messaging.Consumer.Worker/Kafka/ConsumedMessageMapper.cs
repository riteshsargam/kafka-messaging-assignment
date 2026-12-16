using System.Text;
using Confluent.Kafka;
using Messaging.Consumer.Worker.Processing;
using Messaging.Contracts;

namespace Messaging.Consumer.Worker.Kafka;

internal static class ConsumedMessageMapper
{
    public static ConsumedMessage Map(ConsumeResult<string?, byte[]?> result)
    {
        ArgumentNullException.ThrowIfNull(result);

        var headers = result.Message.Headers;
        var headerList = headers is null
            ? []
            : headers.Select(h => new KeyValuePair<string, byte[]?>(h.Key, h.GetValueBytes())).ToArray();

        string? correlationId = null;
        if (headers is not null && headers.TryGetLastBytes(MessageHeaderNames.CorrelationId, out var bytes) && bytes is not null)
        {
            correlationId = Encoding.UTF8.GetString(bytes);
        }

        return new ConsumedMessage(
            result.Topic,
            result.Partition.Value,
            result.Offset.Value,
            result.Message.Key,
            result.Message.Value,
            correlationId,
            result.Message.Timestamp.UtcDateTime,
            headerList);
    }
}
