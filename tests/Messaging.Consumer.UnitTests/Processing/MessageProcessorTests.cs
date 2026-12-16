using Messaging.Consumer.UnitTests.Infrastructure;
using Messaging.Consumer.Worker.Persistence;
using Messaging.Consumer.Worker.Processing;
using Messaging.Contracts;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Moq;

namespace Messaging.Consumer.UnitTests.Processing;

public sealed class MessageProcessorTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 16, 7, 0, 0, TimeSpan.Zero);

    private readonly Mock<IMessageRepository> _repository = new();
    private MessageEntity? _saved;

    public MessageProcessorTests()
    {
        _repository
            .Setup(r => r.AddAsync(It.IsAny<MessageEntity>(), It.IsAny<CancellationToken>()))
            .Callback<MessageEntity, CancellationToken>((entity, _) => _saved = entity)
            .ReturnsAsync(SaveResult.Inserted);
    }

    [Fact]
    public async Task ProcessAsync_ValidMessage_StoresAllColumns()
    {
        var message = TestRecords.ValidEvent();

        var result = await CreateProcessor().ProcessAsync(TestRecords.Consumed(TestRecords.Json(message), offset: 42, correlationId: "corr-7"), CancellationToken.None);

        Assert.Equal(ProcessingResult.Stored(message.MessageId), result);
        Assert.NotNull(_saved);
        Assert.Equal(message.MessageId, _saved.MessageId);
        Assert.Equal(message.Content, _saved.Content);
        Assert.Equal(message.Sender, _saved.Sender);
        Assert.Equal("corr-7", _saved.CorrelationId);
        Assert.Equal(TestRecords.Topic, _saved.KafkaTopic);
        Assert.Equal(1, _saved.KafkaPartition);
        Assert.Equal(42, _saved.KafkaOffset);
        Assert.Equal(message.CreatedAtUtc.UtcDateTime, _saved.CreatedAtUtc);
        Assert.Equal(Now.UtcDateTime, _saved.ConsumedAtUtc);
    }

    [Fact]
    public async Task ProcessAsync_PayloadWithOffsetTimestampAndUnicode_DeserializesCorrectly()
    {
        var messageId = Guid.NewGuid();
        var json = $$"""{"messageId":"{{messageId}}","content":"नमस्ते 👋 你好","sender":"tester","createdAtUtc":"2026-12-16T12:10:00+05:30","schemaVersion":1}""";

        await CreateProcessor().ProcessAsync(TestRecords.Consumed(TestRecords.Utf8(json)), CancellationToken.None);

        Assert.NotNull(_saved);
        Assert.Equal(messageId, _saved.MessageId);
        Assert.Equal("नमस्ते 👋 你好", _saved.Content);
        Assert.Equal(new DateTime(2026, 12, 16, 6, 40, 0, DateTimeKind.Utc), _saved.CreatedAtUtc);
        Assert.Equal(DateTimeKind.Utc, _saved.CreatedAtUtc.Kind);
    }

    [Fact]
    public async Task ProcessAsync_AlreadyStoredMessage_ReturnsDuplicate()
    {
        _repository.Setup(r => r.AddAsync(It.IsAny<MessageEntity>(), It.IsAny<CancellationToken>())).ReturnsAsync(SaveResult.Duplicate);
        var message = TestRecords.ValidEvent();

        var result = await CreateProcessor().ProcessAsync(TestRecords.Consumed(TestRecords.Json(message)), CancellationToken.None);

        Assert.Equal(ProcessingResult.Duplicate(message.MessageId), result);
    }

    [Theory]
    [InlineData("not json at all")]
    [InlineData("{")]
    [InlineData("""{"messageId":"not-a-guid","content":"x","sender":"s","createdAtUtc":"2026-12-16T06:40:00Z"}""")]
    [InlineData("""{"messageId":123,"content":"x","sender":"s","createdAtUtc":"2026-12-16T06:40:00Z"}""")]
    [InlineData("""{"messageId":"6f1c2a8e-3b4d-4c5e-9f10-2a3b4c5d6e7f","content":42,"sender":"s","createdAtUtc":"2026-12-16T06:40:00Z"}""")]
    [InlineData("""{"messageId":"6f1c2a8e-3b4d-4c5e-9f10-2a3b4c5d6e7f","content":"x","sender":"s","createdAtUtc":"yesterday"}""")]
    [InlineData("[1,2,3]")]
    [InlineData("\"just a string\"")]
    public async Task ProcessAsync_MalformedPayload_ReturnsInvalidWithoutTouchingDatabase(string payload)
    {
        var result = await CreateProcessor().ProcessAsync(TestRecords.Consumed(TestRecords.Utf8(payload)), CancellationToken.None);

        Assert.Equal(ProcessingStatus.Invalid, result.Status);
        Assert.Contains("not valid JSON", result.Reason, StringComparison.Ordinal);
        VerifyNothingStored();
    }

    [Fact]
    public async Task ProcessAsync_InvalidUtf8Bytes_ReturnsInvalid()
    {
        var result = await CreateProcessor().ProcessAsync(TestRecords.Consumed([0x7B, 0x22, 0xC3, 0x28, 0x22, 0x3A, 0x31, 0x7D]), CancellationToken.None);

        Assert.Equal(ProcessingStatus.Invalid, result.Status);
        VerifyNothingStored();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ProcessAsync_NullOrEmptyValue_ReturnsInvalid(bool empty)
    {
        var result = await CreateProcessor().ProcessAsync(TestRecords.Consumed(empty ? [] : null), CancellationToken.None);

        Assert.Equal(ProcessingStatus.Invalid, result.Status);
        Assert.Contains("null or empty", result.Reason, StringComparison.Ordinal);
        VerifyNothingStored();
    }

    [Fact]
    public async Task ProcessAsync_JsonNullLiteral_ReturnsInvalid()
    {
        var result = await CreateProcessor().ProcessAsync(TestRecords.Consumed(TestRecords.Utf8("null")), CancellationToken.None);

        Assert.Equal(ProcessingStatus.Invalid, result.Status);
        VerifyNothingStored();
    }

    public static TheoryData<MessagePublishedEvent, string> InvalidMessages => new()
    {
        { TestRecords.ValidEvent() with { MessageId = Guid.Empty }, "messageId" },
        { TestRecords.ValidEvent() with { Content = "   " }, "content" },
        { TestRecords.ValidEvent() with { Content = null! }, "content" },
        { TestRecords.ValidEvent() with { Content = new string('a', MessageContractLimits.MaxContentLength + 1) }, "content" },
        { TestRecords.ValidEvent() with { Sender = "" }, "sender" },
        { TestRecords.ValidEvent() with { Sender = new string('s', MessageContractLimits.MaxSenderLength + 1) }, "sender" },
        { TestRecords.ValidEvent() with { CreatedAtUtc = default }, "createdAtUtc" },
        { TestRecords.ValidEvent() with { SchemaVersion = 2 }, "schemaVersion" },
    };

    [Theory]
    [MemberData(nameof(InvalidMessages))]
    public async Task ProcessAsync_ValidJsonFailingValidation_ReturnsInvalid(MessagePublishedEvent message, string expectedField)
    {
        var result = await CreateProcessor().ProcessAsync(TestRecords.Consumed(TestRecords.Json(message)), CancellationToken.None);

        Assert.Equal(ProcessingStatus.Invalid, result.Status);
        Assert.Contains(expectedField, result.Reason, StringComparison.Ordinal);
        VerifyNothingStored();
    }

    [Fact]
    public async Task ProcessAsync_ContentExactlyAtColumnLimit_IsStored()
    {
        var message = TestRecords.ValidEvent(content: new string('a', MessageContractLimits.MaxContentLength));

        var result = await CreateProcessor().ProcessAsync(TestRecords.Consumed(TestRecords.Json(message)), CancellationToken.None);

        Assert.Equal(ProcessingStatus.Stored, result.Status);
    }

    [Fact]
    public async Task ProcessAsync_UnknownExtraFields_AreIgnored()
    {
        var messageId = Guid.NewGuid();
        var json = $$"""{"messageId":"{{messageId}}","content":"hello","sender":"s","createdAtUtc":"2026-12-16T06:40:00Z","schemaVersion":1,"priority":"high","tags":["a","b"]}""";

        var result = await CreateProcessor().ProcessAsync(TestRecords.Consumed(TestRecords.Utf8(json)), CancellationToken.None);

        Assert.Equal(ProcessingResult.Stored(messageId), result);
    }

    [Fact]
    public async Task ProcessAsync_MissingOptionalFields_UsesDefaults()
    {
        var messageId = Guid.NewGuid();
        var json = $$"""{"messageId":"{{messageId}}","content":"hello","sender":"s","createdAtUtc":"2026-12-16T06:40:00Z"}""";

        var result = await CreateProcessor().ProcessAsync(TestRecords.Consumed(TestRecords.Utf8(json), correlationId: null), CancellationToken.None);

        Assert.Equal(ProcessingStatus.Stored, result.Status);
        Assert.Null(_saved!.CorrelationId);
    }

    [Fact]
    public async Task ProcessAsync_CorrelationIdLongerThanColumn_StoresNull()
    {
        var message = TestRecords.ValidEvent();

        await CreateProcessor().ProcessAsync(TestRecords.Consumed(TestRecords.Json(message), correlationId: new string('c', 101)), CancellationToken.None);

        Assert.Null(_saved!.CorrelationId);
    }

    [Fact]
    public async Task ProcessAsync_DatabaseFailure_PropagatesExceptionToCaller()
    {
        _repository.Setup(r => r.AddAsync(It.IsAny<MessageEntity>(), It.IsAny<CancellationToken>())).ThrowsAsync(new TimeoutException("database timeout"));

        await Assert.ThrowsAsync<TimeoutException>(() =>
            CreateProcessor().ProcessAsync(TestRecords.Consumed(TestRecords.Json(TestRecords.ValidEvent())), CancellationToken.None));
    }

    private MessageProcessor CreateProcessor() =>
        new(_repository.Object, new MessageValidator(), new FakeTimeProvider(Now), NullLogger<MessageProcessor>.Instance);

    private void VerifyNothingStored() =>
        _repository.Verify(r => r.AddAsync(It.IsAny<MessageEntity>(), It.IsAny<CancellationToken>()), Times.Never);
}
