using Messaging.Publisher.Api.Idempotency;
using Messaging.Publisher.Api.Kafka;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Mvc;

namespace Messaging.Publisher.Api.ErrorHandling;

/// <summary>
/// Converts exceptions into RFC 7807 problem details. Stack traces and internal details are never returned.
/// </summary>
public sealed class GlobalExceptionHandler(IProblemDetailsService problemDetailsService, ILogger<GlobalExceptionHandler> logger) : IExceptionHandler
{
    /// <summary>Non-standard status code (nginx convention) used when the client disconnected before the response.</summary>
    public const int ClientClosedRequest = 499;

    public async ValueTask<bool> TryHandleAsync(HttpContext httpContext, Exception exception, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(httpContext);
        ArgumentNullException.ThrowIfNull(exception);

        if (exception is OperationCanceledException && httpContext.RequestAborted.IsCancellationRequested)
        {
            logger.LogInformation("The client disconnected before the request completed");
            httpContext.Response.StatusCode = ClientClosedRequest;
            return true;
        }

        var (statusCode, title, detail) = Map(exception);

        if (statusCode == StatusCodes.Status503ServiceUnavailable)
        {
            logger.LogWarning("Returning 503 Service Unavailable: {Reason}", exception.Message);
            httpContext.Response.Headers.RetryAfter = "5";
        }
        else if (statusCode >= StatusCodes.Status500InternalServerError)
        {
            logger.LogError(exception, "Unhandled exception while processing {RequestMethod} {RequestPath}", httpContext.Request.Method, httpContext.Request.Path);
        }
        else
        {
            logger.LogInformation("Request rejected with {StatusCode}: {Reason}", statusCode, exception.Message);
        }

        httpContext.Response.StatusCode = statusCode;
        var problemDetails = new ProblemDetails { Status = statusCode, Title = title, Detail = detail };

        var written = await problemDetailsService.TryWriteAsync(new ProblemDetailsContext
        {
            HttpContext = httpContext,
            Exception = exception,
            ProblemDetails = problemDetails,
        });

        if (!written)
        {
            await httpContext.Response.WriteAsJsonAsync(problemDetails, cancellationToken);
        }

        return true;
    }

    internal static (int StatusCode, string Title, string Detail) Map(Exception exception) => exception switch
    {
        MessagePublishException => (
            StatusCodes.Status503ServiceUnavailable,
            "Message broker unavailable",
            "Kafka did not acknowledge the message. Retry later; send an Idempotency-Key header to make retries safe."),
        MessageTooLargeException tooLarge => (StatusCodes.Status413PayloadTooLarge, "Message too large", tooLarge.Message),
        IdempotencyKeyConflictException conflict => (StatusCodes.Status422UnprocessableEntity, "Idempotency key conflict", conflict.Message),
        BadHttpRequestException badRequest => (
            badRequest.StatusCode,
            badRequest.StatusCode == StatusCodes.Status413PayloadTooLarge ? "Request body too large" : "Bad request",
            badRequest.Message),
        _ => (
            StatusCodes.Status500InternalServerError,
            "Unexpected error",
            "An unexpected error occurred. Quote the correlation ID when reporting this problem."),
    };
}
