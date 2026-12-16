namespace Messaging.Publisher.Api.Validation;

/// <summary>Outcome of validating a publish request: valid, field errors (400) or too large (413).</summary>
public sealed class RequestValidationResult
{
    private static readonly IReadOnlyDictionary<string, string[]> NoErrors = new Dictionary<string, string[]>();

    private RequestValidationResult(IReadOnlyDictionary<string, string[]> errors, string? payloadTooLargeDetail)
    {
        Errors = errors;
        PayloadTooLargeDetail = payloadTooLargeDetail;
    }

    public static RequestValidationResult Success { get; } = new(NoErrors, null);

    /// <summary>Field-level errors keyed by the JSON property name.</summary>
    public IReadOnlyDictionary<string, string[]> Errors { get; }

    public string? PayloadTooLargeDetail { get; }

    public bool IsPayloadTooLarge => PayloadTooLargeDetail is not null;

    public bool IsValid => Errors.Count == 0 && !IsPayloadTooLarge;

    public static RequestValidationResult Invalid(IReadOnlyDictionary<string, string[]> errors) => new(errors, null);

    public static RequestValidationResult PayloadTooLarge(string detail) => new(NoErrors, detail);
}
