using Messaging.Contracts;
using Microsoft.Extensions.Primitives;

namespace Messaging.Publisher.Api.Middleware;

/// <summary>
/// Reads the <c>X-Correlation-ID</c> request header (or generates one), echoes it in the response
/// and adds it to the logging scope. The ID is also sent to Kafka and stored by the consumer.
/// </summary>
public sealed class CorrelationIdMiddleware(RequestDelegate next, ILogger<CorrelationIdMiddleware> logger)
{
    public const string HeaderName = "X-Correlation-ID";

    public async Task InvokeAsync(HttpContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        var correlationId = ResolveCorrelationId(context.Request.Headers[HeaderName]);
        context.Items[CorrelationIdHttpContextExtensions.ItemKey] = correlationId;
        context.Response.OnStarting(() =>
        {
            context.Response.Headers[HeaderName] = correlationId;
            return Task.CompletedTask;
        });

        using (logger.BeginScope(new Dictionary<string, object> { ["CorrelationId"] = correlationId }))
        {
            await next(context);
        }
    }

    /// <summary>Uses the caller's ID when it is 1-100 visible ASCII characters; otherwise generates a new one.</summary>
    internal static string ResolveCorrelationId(StringValues headerValues)
    {
        var candidate = headerValues.Count == 1 ? headerValues[0] : null;
        return IsValid(candidate) ? candidate! : Guid.NewGuid().ToString();
    }

    private static bool IsValid(string? value) =>
        !string.IsNullOrEmpty(value)
        && value.Length <= MessageContractLimits.MaxCorrelationIdLength
        && value.All(c => c is >= '!' and <= '~');
}

public static class CorrelationIdHttpContextExtensions
{
    internal const string ItemKey = "Messaging.CorrelationId";

    /// <summary>The correlation ID of the current request (falls back to the trace identifier).</summary>
    public static string GetCorrelationId(this HttpContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return context.Items.TryGetValue(ItemKey, out var value) && value is string correlationId
            ? correlationId
            : context.TraceIdentifier;
    }
}
