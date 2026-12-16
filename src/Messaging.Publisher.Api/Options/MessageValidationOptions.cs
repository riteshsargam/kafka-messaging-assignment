using System.ComponentModel.DataAnnotations;
using Messaging.Contracts;

namespace Messaging.Publisher.Api.Options;

/// <summary>Request validation limits (configuration section <c>MessageValidation</c>).</summary>
public sealed class MessageValidationOptions
{
    public const string SectionName = "MessageValidation";

    /// <summary>Maximum content length in characters. Cannot exceed the database column size (4000).</summary>
    [Range(1, MessageContractLimits.MaxContentLength)]
    public int MaxContentLength { get; set; } = MessageContractLimits.MaxContentLength;

    /// <summary>Maximum HTTP request body size enforced by Kestrel; larger requests receive 413.</summary>
    [Range(typeof(long), "1024", "10485760")]
    public long MaxRequestBodyBytes { get; set; } = 65_536;
}
