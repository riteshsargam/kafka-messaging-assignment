using Messaging.Contracts;
using Messaging.Publisher.Api.Middleware;
using Messaging.Publisher.Api.Models;
using Messaging.Publisher.Api.Options;
using Microsoft.AspNetCore.OpenApi;
using Microsoft.Extensions.Options;
using Microsoft.OpenApi;

namespace Messaging.Publisher.Api.OpenApi;

/// <summary>
/// Completes the generated OpenAPI description of <c>POST /api/messages</c>, so that Swagger UI pre-fills a valid
/// example body and offers both optional headers.
/// </summary>
public sealed class PublishMessageOperationTransformer(IOptions<IdempotencyOptions> idempotencyOptions) : IOpenApiOperationTransformer
{
    public Task TransformAsync(OpenApiOperation operation, OpenApiOperationTransformerContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(operation);
        ArgumentNullException.ThrowIfNull(context);

        if (!context.Description.ParameterDescriptions.Any(parameter => parameter.Type == typeof(PublishMessageRequest)))
        {
            return Task.CompletedTask;
        }

        if (operation.RequestBody is OpenApiRequestBody body)
        {
            body.Required = true;
            // The XML comment generator assigns <param> comments that match no OpenAPI parameter (idempotencyKey,
            // cancellationToken) to the request body, so the last of them would become its description.
            body.Description = "The message to publish.";
            foreach (var mediaType in body.Content?.Values ?? Enumerable.Empty<OpenApiMediaType>())
            {
                // The action parameter is nullable only so that an empty body gets one clear validation error. The
                // resulting "oneOf: [null, PublishMessageRequest]" schema makes Swagger UI pre-fill the body with null.
                if (mediaType.Schema?.OneOf?.OfType<OpenApiSchemaReference>().FirstOrDefault() is { } requestSchema)
                {
                    mediaType.Schema = requestSchema;
                }
            }
        }

        operation.Parameters ??= [];
        foreach (var parameter in operation.Parameters.OfType<OpenApiParameter>().Where(parameter => parameter.Name == IdempotencyOptions.HeaderName))
        {
            parameter.Description =
                $"Optional, 1-{idempotencyOptions.Value.MaxKeyLength} visible ASCII characters. A repeated request with the same key " +
                "returns the original result instead of publishing again; the same key with a different payload returns 422.";
        }

        // Read by CorrelationIdMiddleware rather than by the action, so it is not discovered automatically.
        if (!operation.Parameters.Any(parameter => parameter.Name == CorrelationIdMiddleware.HeaderName))
        {
            operation.Parameters.Add(new OpenApiParameter
            {
                Name = CorrelationIdMiddleware.HeaderName,
                In = ParameterLocation.Header,
                Description =
                    $"Optional, 1-{MessageContractLimits.MaxCorrelationIdLength} visible ASCII characters. Echoed in the response, " +
                    "sent to Kafka and stored with the message; generated when missing or invalid.",
                Schema = new OpenApiSchema { Type = JsonSchemaType.String },
            });
        }

        return Task.CompletedTask;
    }
}
