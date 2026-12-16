using System.ComponentModel.DataAnnotations;

namespace Messaging.Publisher.Api.Options;

/// <summary>Settings for the optional <c>Idempotency-Key</c> request header (section <c>Idempotency</c>).</summary>
public sealed class IdempotencyOptions
{
    public const string SectionName = "Idempotency";
    public const string HeaderName = "Idempotency-Key";
    public const string ReplayedHeaderName = "Idempotent-Replayed";

    public bool Enabled { get; set; } = true;

    /// <summary>How long a key is remembered. Keys are kept in memory, so they are lost on restart.</summary>
    [Range(1, 10_080)]
    public int ExpirationMinutes { get; set; } = 60;

    [Range(1, 255)]
    public int MaxKeyLength { get; set; } = 100;
}
