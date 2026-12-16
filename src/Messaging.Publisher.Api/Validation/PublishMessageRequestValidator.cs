using Messaging.Contracts;
using Messaging.Publisher.Api.Models;
using Messaging.Publisher.Api.Options;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.Api.Validation;

public interface IPublishMessageRequestValidator
{
    RequestValidationResult Validate(PublishMessageRequest request);
}

/// <summary>
/// Validates publish requests. Field errors are reported first (400); a content length above the configured
/// limit is reported separately (413) so the caller can tell "too large" apart from "invalid".
/// </summary>
public sealed class PublishMessageRequestValidator(IOptions<MessageValidationOptions> options) : IPublishMessageRequestValidator
{
    public const string ContentField = "content";
    public const string SenderField = "sender";

    public RequestValidationResult Validate(PublishMessageRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        var errors = new Dictionary<string, string[]>(StringComparer.Ordinal);

        if (string.IsNullOrWhiteSpace(request.Content))
        {
            errors[ContentField] = ["The content field is required and must not be empty or whitespace."];
        }

        if (string.IsNullOrWhiteSpace(request.Sender))
        {
            errors[SenderField] = ["The sender field is required and must not be empty or whitespace."];
        }
        else if (request.Sender.Length > MessageContractLimits.MaxSenderLength)
        {
            errors[SenderField] = [$"The sender field must be at most {MessageContractLimits.MaxSenderLength} characters long."];
        }

        if (errors.Count > 0)
        {
            return RequestValidationResult.Invalid(errors);
        }

        var maxContentLength = options.Value.MaxContentLength;
        if (request.Content!.Length > maxContentLength)
        {
            return RequestValidationResult.PayloadTooLarge(
                $"The content is {request.Content.Length} characters long; the maximum allowed is {maxContentLength} characters.");
        }

        return RequestValidationResult.Success;
    }
}
