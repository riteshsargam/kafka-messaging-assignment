using System.Text.Encodings.Web;
using System.Text.Json;

namespace Messaging.Contracts;

/// <summary>JSON serialization of <see cref="MessagePublishedEvent"/> used on both sides of the topic.</summary>
public static class MessageSerializer
{
    /// <summary>Media type written to the <see cref="MessageHeaderNames.ContentType"/> header.</summary>
    public const string ContentType = "application/json";

    /// <summary>camelCase JSON; non-ASCII text is kept readable instead of being escaped.</summary>
    public static JsonSerializerOptions Options { get; } = new(JsonSerializerDefaults.Web)
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    public static string Serialize(MessagePublishedEvent message) => JsonSerializer.Serialize(message, Options);

    /// <exception cref="JsonException">The payload is not valid JSON or does not match the contract types.</exception>
    public static MessagePublishedEvent? Deserialize(ReadOnlySpan<byte> utf8Json) =>
        JsonSerializer.Deserialize<MessagePublishedEvent>(utf8Json, Options);

    /// <exception cref="JsonException">The payload is not valid JSON or does not match the contract types.</exception>
    public static MessagePublishedEvent? Deserialize(string json) =>
        JsonSerializer.Deserialize<MessagePublishedEvent>(json, Options);
}
