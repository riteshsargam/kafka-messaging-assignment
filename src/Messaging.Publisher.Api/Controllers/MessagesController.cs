using Messaging.Publisher.Api.Middleware;
using Messaging.Publisher.Api.Models;
using Messaging.Publisher.Api.Options;
using Messaging.Publisher.Api.Services;
using Messaging.Publisher.Api.Validation;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.Api.Controllers;

/// <summary>Accepts messages from users and publishes them to Kafka.</summary>
[ApiController]
[Route("api/messages")]
public sealed class MessagesController(
    IPublishMessageRequestValidator validator,
    IMessagePublishingService publishingService,
    IOptions<IdempotencyOptions> idempotencyOptions) : ControllerBase
{
    /// <summary>Publishes a message to the Kafka topic.</summary>
    /// <remarks>
    /// Returns 202 Accepted once Kafka has acknowledged the message; the consumer stores it in SQL Server asynchronously.
    /// Send <c>X-Correlation-ID</c> to trace the message end to end and <c>Idempotency-Key</c> to make retries safe.
    /// </remarks>
    /// <param name="request">The message to publish.</param>
    /// <param name="idempotencyKey">Optional. A repeated request with the same key returns the original result instead of publishing again.</param>
    /// <param name="cancellationToken">Cancelled when the client disconnects.</param>
    /// <response code="202">Kafka acknowledged the message.</response>
    /// <response code="400">The request is invalid: missing or blank fields, wrong types, malformed JSON or an empty body.</response>
    /// <response code="413">The message exceeds the configured size limit.</response>
    /// <response code="415">The content type is not application/json.</response>
    /// <response code="422">The idempotency key was already used with a different payload.</response>
    /// <response code="503">Kafka is unavailable; retry later.</response>
    [HttpPost]
    [Consumes("application/json")]
    [ProducesResponseType<PublishMessageResponse>(StatusCodes.Status202Accepted, "application/json")]
    [ProducesResponseType<ValidationProblemDetails>(StatusCodes.Status400BadRequest, "application/problem+json")]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status413PayloadTooLarge, "application/problem+json")]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status415UnsupportedMediaType, "application/problem+json")]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status422UnprocessableEntity, "application/problem+json")]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status503ServiceUnavailable, "application/problem+json")]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status500InternalServerError, "application/problem+json")]
    public async Task<IActionResult> PublishAsync(
        [FromBody] PublishMessageRequest? request,
        [FromHeader(Name = IdempotencyOptions.HeaderName)] string? idempotencyKey,
        CancellationToken cancellationToken)
    {
        // Nullable so that an empty body or a JSON null gets one clear error instead of the framework's generic ones.
        if (request is null)
        {
            ModelState.AddModelError("body", "A JSON request body with the content and sender fields is required.");
            return ValidationProblem(ModelState);
        }

        var validation = validator.Validate(request);
        if (validation.IsPayloadTooLarge)
        {
            return Problem(
                statusCode: StatusCodes.Status413PayloadTooLarge,
                title: "Message too large",
                detail: validation.PayloadTooLargeDetail);
        }

        if (!validation.IsValid)
        {
            foreach (var (field, messages) in validation.Errors)
            {
                foreach (var message in messages)
                {
                    ModelState.AddModelError(field, message);
                }
            }

            return ValidationProblem(ModelState);
        }

        if (idempotencyKey is not null && !IsValidIdempotencyKey(idempotencyKey))
        {
            ModelState.AddModelError(
                IdempotencyOptions.HeaderName,
                $"The {IdempotencyOptions.HeaderName} header must be 1-{idempotencyOptions.Value.MaxKeyLength} visible ASCII characters.");
            return ValidationProblem(ModelState);
        }

        var command = new PublishMessageCommand(request.Content!, request.Sender!, HttpContext.GetCorrelationId(), idempotencyKey);
        var outcome = await publishingService.PublishAsync(command, cancellationToken);

        if (outcome.IsReplay)
        {
            Response.Headers[IdempotencyOptions.ReplayedHeaderName] = "true";
        }

        var result = outcome.Result;
        return Accepted(new PublishMessageResponse(result.MessageId, result.Topic, result.Partition, result.Offset, "Published"));
    }

    private bool IsValidIdempotencyKey(string key) =>
        key.Length > 0
        && key.Length <= idempotencyOptions.Value.MaxKeyLength
        && key.All(c => c is >= '!' and <= '~');
}
