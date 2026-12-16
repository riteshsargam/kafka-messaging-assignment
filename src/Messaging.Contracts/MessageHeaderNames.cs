namespace Messaging.Contracts;

/// <summary>Kafka header names that are part of the message contract.</summary>
public static class MessageHeaderNames
{
    /// <summary>Correlation ID propagated from the HTTP request (<c>X-Correlation-ID</c>) to the consumer.</summary>
    public const string CorrelationId = "correlation-id";

    /// <summary>The <see cref="MessagePublishedEvent.MessageId"/>, duplicated in a header for tooling.</summary>
    public const string MessageId = "message-id";

    /// <summary>Media type of the message value.</summary>
    public const string ContentType = "content-type";

    /// <summary>The <see cref="MessagePublishedEvent.SchemaVersion"/> of the payload.</summary>
    public const string SchemaVersion = "schema-version";
}
