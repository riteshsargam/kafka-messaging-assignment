using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Messaging.Contracts;
using Messaging.Publisher.Api.Kafka;
using Messaging.Publisher.Api.Options;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Testing;
using Moq;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace Messaging.Publisher.UnitTests.Kafka;

public sealed class KafkaMessagePublisherTests
{
    private readonly Mock<IProducer<string, string>> _producer = new();
    private readonly FakeLogger<KafkaMessagePublisher> _logger = new();
    private Message<string, string>? _producedMessage;
    private string? _producedTopic;

    public KafkaMessagePublisherTests()
    {
        _producer
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((string topic, Message<string, string> message, CancellationToken _) =>
            {
                _producedTopic = topic;
                _producedMessage = message;
                return new DeliveryResult<string, string>
                {
                    Topic = topic,
                    Partition = new Partition(2),
                    Offset = new Offset(41),
                    Message = message,
                    Status = PersistenceStatus.Persisted,
                };
            });
    }

    [Fact]
    public async Task PublishAsync_ValidMessage_ProducesToConfiguredTopicAndReturnsPosition()
    {
        var message = CreateMessage();

        var result = await CreatePublisher(topic: "orders.messages").PublishAsync(message, "corr-1", CancellationToken.None);

        Assert.Equal("orders.messages", _producedTopic);
        Assert.Equal(new PublishResult(message.MessageId, "orders.messages", 2, 41), result);
    }

    [Fact]
    public async Task PublishAsync_ValidMessage_UsesSenderAsKey()
    {
        await CreatePublisher().PublishAsync(CreateMessage(sender: "order-service"), "corr-1", CancellationToken.None);

        Assert.Equal("order-service", _producedMessage!.Key);
    }

    [Fact]
    public async Task PublishAsync_ValidMessage_WritesContractJsonPayload()
    {
        var message = CreateMessage(content: "नमस्ते 👋 \"quoted\"");

        await CreatePublisher().PublishAsync(message, "corr-1", CancellationToken.None);

        using var json = JsonDocument.Parse(_producedMessage!.Value);
        var root = json.RootElement;
        Assert.Equal(message.MessageId, root.GetProperty("messageId").GetGuid());
        Assert.Equal(message.Content, root.GetProperty("content").GetString());
        Assert.Equal(message.Sender, root.GetProperty("sender").GetString());
        Assert.Equal(message.CreatedAtUtc, root.GetProperty("createdAtUtc").GetDateTimeOffset());
        Assert.Equal(1, root.GetProperty("schemaVersion").GetInt32());
        Assert.Equal(message, MessageSerializer.Deserialize(_producedMessage.Value));
    }

    [Fact]
    public async Task PublishAsync_ValidMessage_AddsCorrelationAndMessageIdHeaders()
    {
        var message = CreateMessage();

        await CreatePublisher().PublishAsync(message, "corr-42", CancellationToken.None);

        var headers = _producedMessage!.Headers;
        Assert.Equal("corr-42", Header(headers, MessageHeaderNames.CorrelationId));
        Assert.Equal(message.MessageId.ToString(), Header(headers, MessageHeaderNames.MessageId));
        Assert.Equal("application/json", Header(headers, MessageHeaderNames.ContentType));
        Assert.Equal("1", Header(headers, MessageHeaderNames.SchemaVersion));
    }

    [Fact]
    public async Task PublishAsync_BrokerUnavailable_ThrowsMessagePublishExceptionAndLogsError()
    {
        _producer
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ProduceException<string, string>(new Error(ErrorCode.Local_MsgTimedOut, "Message timed out"), new DeliveryResult<string, string>()));

        var exception = await Assert.ThrowsAsync<MessagePublishException>(() =>
            CreatePublisher().PublishAsync(CreateMessage(), "corr-1", CancellationToken.None));

        Assert.Equal(ErrorCode.Local_MsgTimedOut, exception.ErrorCode);
        var record = _logger.Collector.LatestRecord;
        Assert.Equal(LogLevel.Error, record.Level);
        Assert.IsType<ProduceException<string, string>>(record.Exception);
    }

    [Fact]
    public async Task PublishAsync_BrokerRejectsSize_ThrowsMessageTooLargeException()
    {
        _producer
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ProduceException<string, string>(new Error(ErrorCode.MsgSizeTooLarge, "Message size too large"), new DeliveryResult<string, string>()));

        await Assert.ThrowsAsync<MessageTooLargeException>(() => CreatePublisher().PublishAsync(CreateMessage(), "corr-1", CancellationToken.None));
    }

    [Fact]
    public async Task PublishAsync_SerializedMessageAboveLimit_ThrowsWithoutProducing()
    {
        var exception = await Assert.ThrowsAsync<MessageTooLargeException>(() =>
            CreatePublisher(messageMaxBytes: 1024).PublishAsync(CreateMessage(content: new string('a', 2000)), "corr-1", CancellationToken.None));

        Assert.Equal(1024, exception.MaxBytes);
        Assert.True(exception.ActualBytes > 1024);
        _producer.Verify(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task PublishAsync_Success_LogsMessageIdTopicPartitionAndOffset()
    {
        var message = CreateMessage();

        await CreatePublisher().PublishAsync(message, "corr-1", CancellationToken.None);

        var record = _logger.Collector.LatestRecord;
        Assert.Equal(LogLevel.Information, record.Level);
        Assert.Equal(message.MessageId.ToString(), record.GetStructuredStateValue("MessageId"));
        Assert.Equal("messages", record.GetStructuredStateValue("KafkaTopic"));
        Assert.Equal("2", record.GetStructuredStateValue("KafkaPartition"));
        Assert.Equal("41", record.GetStructuredStateValue("KafkaOffset"));
    }

    [Fact]
    public void Dispose_FlushesProducer()
    {
        CreatePublisher().Dispose();

        _producer.Verify(p => p.Flush(It.IsAny<TimeSpan>()), Times.Once);
    }

    private KafkaMessagePublisher CreatePublisher(string topic = "messages", int messageMaxBytes = 1_000_000)
    {
        var options = new KafkaOptions
        {
            BootstrapServers = "localhost:29092",
            Topic = new KafkaTopicOptions { Name = topic },
            Producer = new KafkaProducerOptions { MessageMaxBytes = messageMaxBytes },
        };
        return new KafkaMessagePublisher(_producer.Object, MsOptions.Create(options), _logger);
    }

    private static MessagePublishedEvent CreateMessage(string content = "Order 1234 has been placed", string sender = "order-service") => new()
    {
        MessageId = Guid.NewGuid(),
        Content = content,
        Sender = sender,
        CreatedAtUtc = new DateTimeOffset(2026, 12, 16, 6, 40, 0, TimeSpan.Zero),
    };

    private static string? Header(Headers headers, string key) =>
        headers.TryGetLastBytes(key, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;
}
