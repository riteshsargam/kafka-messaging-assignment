using System.Security.Cryptography;
using System.Text;

namespace Messaging.Publisher.Api.Idempotency;

/// <summary>
/// Name-based (version 5, RFC 9562) UUIDs. The same sender and idempotency key always give the same message ID,
/// so a client retry after an ambiguous failure (for example a timeout after Kafka actually stored the message)
/// is deduplicated by the consumer's unique MessageId constraint, even after the publisher restarted.
/// </summary>
internal static class DeterministicMessageId
{
    /// <summary>Namespace for message IDs of this application (a fixed, randomly generated UUID).</summary>
    private static readonly Guid Namespace = new("8c2f6a4e-5b1d-4f7e-9a3c-1d2e3f4a5b6c");

    public static Guid FromIdempotencyKey(string sender, string idempotencyKey)
    {
        ArgumentNullException.ThrowIfNull(sender);
        ArgumentNullException.ThrowIfNull(idempotencyKey);

        var namespaceBytes = Namespace.ToByteArray(bigEndian: true);
        var nameBytes = Encoding.UTF8.GetBytes($"{sender}\u001F{idempotencyKey}");
        var input = new byte[namespaceBytes.Length + nameBytes.Length];
        namespaceBytes.CopyTo(input, 0);
        nameBytes.CopyTo(input, namespaceBytes.Length);

        // SHA-1 is mandated by the UUID v5 algorithm; it is used for identity, not for security.
#pragma warning disable CA5350
        var hash = SHA1.HashData(input);
#pragma warning restore CA5350

        var bytes = hash.AsSpan(0, 16).ToArray();
        bytes[6] = (byte)((bytes[6] & 0x0F) | 0x50); // version 5
        bytes[8] = (byte)((bytes[8] & 0x3F) | 0x80); // RFC variant
        return new Guid(bytes, bigEndian: true);
    }
}
