using System.Security.Cryptography;
using System.Text;

namespace Messaging.Publisher.Api.Idempotency;

/// <summary>Stable hash of the request payload, used to detect an idempotency key reused with different content.</summary>
internal static class RequestFingerprint
{
    public static string Compute(string sender, string content)
    {
        ArgumentNullException.ThrowIfNull(sender);
        ArgumentNullException.ThrowIfNull(content);

        // U+001F (unit separator) keeps ("ab", "c") and ("a", "bc") distinct.
        var bytes = Encoding.UTF8.GetBytes($"{sender}\u001F{content}");
        return Convert.ToHexString(SHA256.HashData(bytes));
    }
}
