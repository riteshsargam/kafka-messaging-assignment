namespace Messaging.Consumer.Worker.Processing;

/// <summary>A Kafka record as seen by message processing, independent of the Kafka client types.</summary>
public sealed record ConsumedMessage(
    string Topic,
    int Partition,
    long Offset,
    string? Key,
    byte[]? Value,
    string? CorrelationId,
    DateTime TimestampUtc,
    IReadOnlyList<KeyValuePair<string, byte[]?>> Headers)
{
    /// <summary>The record position in the conventional <c>topic[partition]@offset</c> form.</summary>
    public string Position => $"{Topic}[{Partition}]@{Offset}";
}

public enum ProcessingStatus
{
    /// <summary>A new row was inserted.</summary>
    Stored,

    /// <summary>A row with the same MessageId already exists; nothing was inserted.</summary>
    Duplicate,

    /// <summary>The message can never be stored (malformed or invalid); it belongs in the dead-letter topic.</summary>
    Invalid,
}

public sealed record ProcessingResult(ProcessingStatus Status, Guid? MessageId, string? Reason)
{
    public static ProcessingResult Stored(Guid messageId) => new(ProcessingStatus.Stored, messageId, null);

    public static ProcessingResult Duplicate(Guid messageId) => new(ProcessingStatus.Duplicate, messageId, null);

    public static ProcessingResult Invalid(string reason, Guid? messageId = null) => new(ProcessingStatus.Invalid, messageId, reason);
}
