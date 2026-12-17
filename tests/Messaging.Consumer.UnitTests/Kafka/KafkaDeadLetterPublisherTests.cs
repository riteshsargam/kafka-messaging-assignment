using System.Text;
using Confluent.Kafka;
using Messaging.Consumer.UnitTests.Infrastructure;
using Messaging.Consumer.Worker.Kafka;
using Messaging.Consumer.Worker.Options;
using Messaging.Consumer.Worker.Processing;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Moq;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace Messaging.Consumer.UnitTests.Kafka;

public sealed class KafkaDeadLetterPublisherTests
{
    private readonly Mock<IProducer<string?, byte[]?>> _producer = new();
    private string? _topic;
    private Message<string?, byte[]?>? _message;

    public KafkaDeadLetterPublisherTests()
    {
        _producer
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string?, byte[]?>>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((string topic, Message<string?, byte[]?> message, CancellationToken _) =>
            {
                _topic = topic;
                _message = message;
                return new DeliveryResult<string?, byte[]?> { Topic = topic, Partition = new Partition(0), Offset = new Offset(3), Message = message };
            });
    }

    [Fact]
    public async Task PublishAsync_PoisonMessage_KeepsOriginalPayloadAndAddsFailureHeaders()
    {
        var payload = TestRecords.Utf8("{ this is not json");
        var message = TestRecords.Consumed(payload, offset: 42, correlationId: "corr-1") with
        {
            Headers = [new KeyValuePair<string, byte[]?>("correlation-id", TestRecords.Utf8("corr-1"))],
        };

        await CreatePublisher().PublishAsync(message, "The message value is not valid JSON", new FormatException("bad"), CancellationToken.None);

        Assert.Equal("messages.dlt", _topic);
        Assert.NotNull(_message);
        Assert.Equal("order-service", _message.Key);
        Assert.Equal(payload, _message.Value);
        Assert.Equal("corr-1", Header("correlation-id"));
        Assert.Equal("The message value is not valid JSON", Header(DeadLetterHeaderNames.Reason));
        Assert.Equal("System.FormatException", Header(DeadLetterHeaderNames.ExceptionType));
        Assert.Equal(TestRecords.Topic, Header(DeadLetterHeaderNames.OriginalTopic));
        Assert.Equal("1", Header(DeadLetterHeaderNames.OriginalPartition));
        Assert.Equal("42", Header(DeadLetterHeaderNames.OriginalOffset));
        Assert.Equal("messages-consumer", Header(DeadLetterHeaderNames.ConsumerGroup));
        Assert.Equal("2026-12-16T07:00:00.0000000+00:00", Header(DeadLetterHeaderNames.FailedAtUtc));
    }

    [Fact]
    public async Task PublishAsync_VeryLongReason_TruncatesReasonHeader()
    {
        await CreatePublisher().PublishAsync(TestRecords.Consumed(null), new string('r', 5000), null, CancellationToken.None);

        Assert.Equal(2000, Header(DeadLetterHeaderNames.Reason)!.Length);
        Assert.Null(Header(DeadLetterHeaderNames.ExceptionType));
    }

    [Fact]
    public async Task PublishAsync_KafkaUnavailable_ThrowsSoTheCallerDoesNotCommit()
    {
        _producer
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string?, byte[]?>>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ProduceException<string?, byte[]?>(new Error(ErrorCode.Local_MsgTimedOut), new DeliveryResult<string?, byte[]?>()));

        await Assert.ThrowsAsync<ProduceException<string?, byte[]?>>(() =>
            CreatePublisher().PublishAsync(TestRecords.Consumed(null), "reason", null, CancellationToken.None));
    }

    [Fact]
    public async Task PublishAsync_WhenTopicIsMissing_RecreatesTheTopicAndRethrows()
    {
        _producer
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string?, byte[]?>>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ProduceException<string?, byte[]?>(new Error(ErrorCode.UnknownTopicOrPart), new DeliveryResult<string?, byte[]?>()));

        await Assert.ThrowsAsync<ProduceException<string?, byte[]?>>(() =>
            CreatePublisher().PublishAsync(TestRecords.Consumed(null), "reason", null, CancellationToken.None));

        _topicInitializer.Verify(i => i.EnsureTopicExistsAsync(It.IsAny<CancellationToken>()), Times.Once);
    }

    private readonly Mock<IDeadLetterTopicInitializer> _topicInitializer = new();

    private KafkaDeadLetterPublisher CreatePublisher() =>
        new(
            _producer.Object,
            _topicInitializer.Object,
            MsOptions.Create(new KafkaConsumerOptions { GroupId = "messages-consumer", DeadLetter = new DeadLetterOptions { Topic = "messages.dlt" } }),
            new FakeTimeProvider(new DateTimeOffset(2026, 12, 16, 7, 0, 0, TimeSpan.Zero)),
            NullLogger<KafkaDeadLetterPublisher>.Instance);

    private string? Header(string key) =>
        _message!.Headers.TryGetLastBytes(key, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;
}
