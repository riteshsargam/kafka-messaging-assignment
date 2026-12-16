namespace Messaging.Contracts;

/// <summary>
/// Hard limits of the message contract. They match the column sizes of the <c>dbo.Messages</c> table,
/// so any message the publisher accepts can also be stored by the consumer.
/// </summary>
public static class MessageContractLimits
{
    /// <summary>Maximum content length in UTF-16 code units; matches <c>Content NVARCHAR(4000)</c>.</summary>
    public const int MaxContentLength = 4000;

    /// <summary>Maximum sender length; matches <c>Sender NVARCHAR(100)</c>.</summary>
    public const int MaxSenderLength = 100;

    /// <summary>Maximum correlation ID length; matches <c>CorrelationId NVARCHAR(100)</c>.</summary>
    public const int MaxCorrelationIdLength = 100;
}
