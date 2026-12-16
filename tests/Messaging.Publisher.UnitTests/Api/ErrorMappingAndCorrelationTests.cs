using Messaging.Publisher.Api.ErrorHandling;
using Messaging.Publisher.Api.Idempotency;
using Messaging.Publisher.Api.Kafka;
using Messaging.Publisher.Api.Middleware;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Primitives;

namespace Messaging.Publisher.UnitTests.Api;

public sealed class ErrorMappingAndCorrelationTests
{
    [Fact]
    public void Map_MessagePublishException_Returns503()
    {
        var (status, _, detail) = GlobalExceptionHandler.Map(new MessagePublishException("down", new InvalidOperationException(), Confluent.Kafka.ErrorCode.Local_Transport));

        Assert.Equal(StatusCodes.Status503ServiceUnavailable, status);
        Assert.DoesNotContain("down", detail, StringComparison.Ordinal);
    }

    [Fact]
    public void Map_MessageTooLargeException_Returns413()
    {
        Assert.Equal(StatusCodes.Status413PayloadTooLarge, GlobalExceptionHandler.Map(new MessageTooLargeException(2000, 1000)).StatusCode);
    }

    [Fact]
    public void Map_IdempotencyConflict_Returns422()
    {
        Assert.Equal(StatusCodes.Status422UnprocessableEntity, GlobalExceptionHandler.Map(new IdempotencyKeyConflictException("k")).StatusCode);
    }

    [Fact]
    public void Map_UnexpectedException_Returns500WithoutInternalDetails()
    {
        var (status, _, detail) = GlobalExceptionHandler.Map(new InvalidOperationException("connection string with password=secret"));

        Assert.Equal(StatusCodes.Status500InternalServerError, status);
        Assert.DoesNotContain("secret", detail, StringComparison.Ordinal);
    }

    [Fact]
    public void ResolveCorrelationId_ValidHeader_UsesIt()
    {
        Assert.Equal("order-1234.trace_01", CorrelationIdMiddleware.ResolveCorrelationId(new StringValues("order-1234.trace_01")));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("has space")]
    [InlineData("tab\there")]
    public void ResolveCorrelationId_MissingOrInvalidHeader_GeneratesGuid(string? header)
    {
        var correlationId = CorrelationIdMiddleware.ResolveCorrelationId(header is null ? StringValues.Empty : new StringValues(header));

        Assert.True(Guid.TryParse(correlationId, out _));
    }

    [Fact]
    public void ResolveCorrelationId_HeaderLongerThan100Characters_GeneratesGuid()
    {
        var correlationId = CorrelationIdMiddleware.ResolveCorrelationId(new StringValues(new string('a', 101)));

        Assert.True(Guid.TryParse(correlationId, out _));
    }

    [Fact]
    public void ResolveCorrelationId_MultipleHeaderValues_GeneratesGuid()
    {
        var correlationId = CorrelationIdMiddleware.ResolveCorrelationId(new StringValues(["a", "b"]));

        Assert.True(Guid.TryParse(correlationId, out _));
    }
}
