namespace Messaging.Publisher.Api.Models;

/// <summary>Request body for <c>POST /api/messages</c>.</summary>
public sealed class PublishMessageRequest
{
    /// <summary>The message text. Required; must not be empty or whitespace.</summary>
    /// <example>Order 1234 has been placed</example>
    public string? Content { get; set; }

    /// <summary>Who sent the message (1-100 characters). Also used as the Kafka message key.</summary>
    /// <example>order-service</example>
    public string? Sender { get; set; }
}
