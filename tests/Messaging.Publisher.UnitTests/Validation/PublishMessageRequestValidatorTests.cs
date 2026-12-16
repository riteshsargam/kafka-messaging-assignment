using Messaging.Publisher.Api.Models;
using Messaging.Publisher.Api.Options;
using Messaging.Publisher.Api.Validation;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.UnitTests.Validation;

public sealed class PublishMessageRequestValidatorTests
{
    private static PublishMessageRequestValidator CreateValidator(int maxContentLength = 4000) =>
        new(Microsoft.Extensions.Options.Options.Create(new MessageValidationOptions { MaxContentLength = maxContentLength }));

    [Fact]
    public void Validate_ValidRequest_ReturnsSuccess()
    {
        var result = CreateValidator().Validate(new PublishMessageRequest { Content = "Order 1234 has been placed", Sender = "order-service" });

        Assert.True(result.IsValid);
        Assert.Empty(result.Errors);
        Assert.False(result.IsPayloadTooLarge);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("\t\r\n")]
    public void Validate_EmptyNullOrWhitespaceContent_ReturnsContentError(string? content)
    {
        var result = CreateValidator().Validate(new PublishMessageRequest { Content = content, Sender = "order-service" });

        Assert.False(result.IsValid);
        Assert.Contains(PublishMessageRequestValidator.ContentField, result.Errors.Keys);
        Assert.False(result.IsPayloadTooLarge);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("  ")]
    public void Validate_MissingSender_ReturnsSenderError(string? sender)
    {
        var result = CreateValidator().Validate(new PublishMessageRequest { Content = "hello", Sender = sender });

        Assert.False(result.IsValid);
        Assert.Contains(PublishMessageRequestValidator.SenderField, result.Errors.Keys);
    }

    [Fact]
    public void Validate_SenderLongerThan100Characters_ReturnsSenderError()
    {
        var result = CreateValidator().Validate(new PublishMessageRequest { Content = "hello", Sender = new string('s', 101) });

        Assert.Contains(PublishMessageRequestValidator.SenderField, result.Errors.Keys);
    }

    [Fact]
    public void Validate_SenderOfExactly100Characters_ReturnsSuccess()
    {
        var result = CreateValidator().Validate(new PublishMessageRequest { Content = "hello", Sender = new string('s', 100) });

        Assert.True(result.IsValid);
    }

    [Fact]
    public void Validate_BothFieldsMissing_ReturnsBothErrors()
    {
        var result = CreateValidator().Validate(new PublishMessageRequest());

        Assert.Equal(2, result.Errors.Count);
    }

    [Fact]
    public void Validate_ContentAtConfiguredLimit_ReturnsSuccess()
    {
        var result = CreateValidator(maxContentLength: 50).Validate(new PublishMessageRequest { Content = new string('a', 50), Sender = "s" });

        Assert.True(result.IsValid);
    }

    [Fact]
    public void Validate_ContentOneCharacterAboveLimit_ReturnsPayloadTooLarge()
    {
        var result = CreateValidator(maxContentLength: 50).Validate(new PublishMessageRequest { Content = new string('a', 51), Sender = "s" });

        Assert.False(result.IsValid);
        Assert.True(result.IsPayloadTooLarge);
        Assert.Contains("51", result.PayloadTooLargeDetail, StringComparison.Ordinal);
        Assert.Contains("50", result.PayloadTooLargeDetail, StringComparison.Ordinal);
    }

    [Fact]
    public void Validate_InvalidSenderAndTooLargeContent_ReportsFieldErrorFirst()
    {
        var result = CreateValidator(maxContentLength: 5).Validate(new PublishMessageRequest { Content = "too long content", Sender = " " });

        Assert.False(result.IsPayloadTooLarge);
        Assert.Contains(PublishMessageRequestValidator.SenderField, result.Errors.Keys);
    }

    [Fact]
    public void Validate_NullRequest_Throws()
    {
        Assert.Throws<ArgumentNullException>(() => CreateValidator().Validate(null!));
    }
}
