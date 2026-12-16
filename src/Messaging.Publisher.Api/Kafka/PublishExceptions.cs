using Confluent.Kafka;

namespace Messaging.Publisher.Api.Kafka;

/// <summary>Kafka did not acknowledge a message (broker down, timeout, ...). Mapped to 503 Service Unavailable.</summary>
public sealed class MessagePublishException : Exception
{
    public MessagePublishException(string message, Exception innerException, ErrorCode errorCode)
        : base(message, innerException)
    {
        ErrorCode = errorCode;
    }

    public ErrorCode ErrorCode { get; }
}

/// <summary>The serialized message is larger than the configured limit. Mapped to 413 Payload Too Large.</summary>
public sealed class MessageTooLargeException : Exception
{
    public MessageTooLargeException(int actualBytes, int maxBytes)
        : base($"The serialized message is {actualBytes} bytes; the maximum allowed is {maxBytes} bytes.")
    {
        ActualBytes = actualBytes;
        MaxBytes = maxBytes;
    }

    public int ActualBytes { get; }

    public int MaxBytes { get; }
}
