using Messaging.Contracts;
using Messaging.Publisher.Api.Idempotency;
using Messaging.Publisher.Api.Kafka;
using Messaging.Publisher.Api.Options;
using Messaging.Publisher.Api.Services;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Moq;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace Messaging.Publisher.UnitTests.Services;

public sealed class MessagePublishingServiceTests : IDisposable
{
    private static readonly DateTimeOffset Now = new(2026, 12, 16, 6, 40, 0, TimeSpan.Zero);

    private readonly Mock<IMessagePublisher> _publisher = new();
    private readonly List<(MessagePublishedEvent Message, string CorrelationId)> _published = [];
    private readonly ServiceProvider _cacheProvider = new ServiceCollection().AddHybridCache().Services.BuildServiceProvider();
    private readonly FakeTimeProvider _timeProvider = new(Now);

    public MessagePublishingServiceTests()
    {
        _publisher
            .Setup(p => p.PublishAsync(It.IsAny<MessagePublishedEvent>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((MessagePublishedEvent message, string correlationId, CancellationToken _) =>
            {
                lock (_published)
                {
                    _published.Add((message, correlationId));
                    return new PublishResult(message.MessageId, "messages", 1, _published.Count - 1);
                }
            });
    }

    public void Dispose() => _cacheProvider.Dispose();

    [Fact]
    public async Task PublishAsync_ValidCommand_BuildsEventFromCommand()
    {
        var outcome = await CreateService().PublishAsync(new PublishMessageCommand("Order 1234", "order-service", "corr-1"), CancellationToken.None);

        var (message, correlationId) = Assert.Single(_published);
        Assert.NotEqual(Guid.Empty, message.MessageId);
        Assert.Equal("Order 1234", message.Content);
        Assert.Equal("order-service", message.Sender);
        Assert.Equal(Now, message.CreatedAtUtc);
        Assert.Equal(MessagePublishedEvent.CurrentSchemaVersion, message.SchemaVersion);
        Assert.Equal("corr-1", correlationId);
        Assert.Equal(message.MessageId, outcome.Result.MessageId);
        Assert.False(outcome.IsReplay);
    }

    [Fact]
    public async Task PublishAsync_ManyCommands_GeneratesUniqueMessageIds()
    {
        var service = CreateService();

        for (var i = 0; i < 100; i++)
        {
            await service.PublishAsync(new PublishMessageCommand($"message {i}", "sender", $"corr-{i}"), CancellationToken.None);
        }

        Assert.Equal(100, _published.Select(p => p.Message.MessageId).Distinct().Count());
    }

    [Fact]
    public async Task PublishAsync_SameIdempotencyKeyTwice_PublishesOnceAndReplaysResult()
    {
        var service = CreateService();
        var command = new PublishMessageCommand("Order 1234", "order-service", "corr-1", IdempotencyKey: "key-1");

        var first = await service.PublishAsync(command, CancellationToken.None);
        var second = await service.PublishAsync(command with { CorrelationId = "corr-2" }, CancellationToken.None);

        Assert.Single(_published);
        Assert.False(first.IsReplay);
        Assert.True(second.IsReplay);
        Assert.Equal(first.Result, second.Result);
    }

    [Fact]
    public async Task PublishAsync_SameIdempotencyKeyWithDifferentPayload_ThrowsConflict()
    {
        var service = CreateService();
        await service.PublishAsync(new PublishMessageCommand("first", "order-service", "c1", "key-1"), CancellationToken.None);

        await Assert.ThrowsAsync<IdempotencyKeyConflictException>(() =>
            service.PublishAsync(new PublishMessageCommand("second", "order-service", "c2", "key-1"), CancellationToken.None));
        Assert.Single(_published);
    }

    [Fact]
    public async Task PublishAsync_IdempotencyDisabled_PublishesEveryRequestWithNewIds()
    {
        var service = CreateService(idempotencyEnabled: false);
        var command = new PublishMessageCommand("Order 1234", "order-service", "corr-1", "key-1");

        await service.PublishAsync(command, CancellationToken.None);
        await service.PublishAsync(command, CancellationToken.None);

        Assert.Equal(2, _published.Count);
        Assert.NotEqual(_published[0].Message.MessageId, _published[1].Message.MessageId);
    }

    [Fact]
    public async Task PublishAsync_PublishFails_DoesNotRememberIdempotencyKey()
    {
        var service = CreateService();
        var command = new PublishMessageCommand("Order 1234", "order-service", "corr-1", "key-1");
        _publisher
            .SetupSequence(p => p.PublishAsync(It.IsAny<MessagePublishedEvent>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new MessagePublishException("broker down", new InvalidOperationException(), Confluent.Kafka.ErrorCode.Local_MsgTimedOut))
            .ReturnsAsync(new PublishResult(Guid.NewGuid(), "messages", 0, 7));

        await Assert.ThrowsAsync<MessagePublishException>(() => service.PublishAsync(command, CancellationToken.None));
        var retry = await service.PublishAsync(command, CancellationToken.None);

        Assert.False(retry.IsReplay);
        Assert.Equal(7, retry.Result.Offset);
    }

    [Fact]
    public async Task PublishAsync_IdempotencyKeyAfterCacheLoss_ReusesTheSameMessageId()
    {
        var command = new PublishMessageCommand("Order 1234", "order-service", "corr-1", "key-1");
        using var otherCacheProvider = new ServiceCollection().AddHybridCache().Services.BuildServiceProvider();
        var idempotencyOptions = MsOptions.Create(new IdempotencyOptions());
        var restartedService = new MessagePublishingService(
            _publisher.Object,
            new HybridCacheIdempotencyStore(otherCacheProvider.GetRequiredService<HybridCache>(), idempotencyOptions),
            idempotencyOptions,
            _timeProvider,
            NullLogger<MessagePublishingService>.Instance);

        var first = await CreateService().PublishAsync(command, CancellationToken.None);
        var afterRestart = await restartedService.PublishAsync(command, CancellationToken.None);

        Assert.Equal(first.Result.MessageId, afterRestart.Result.MessageId);
        Assert.Equal(2, _published.Count);
    }

    [Fact]
    public void DeterministicMessageId_SameInputs_ReturnsSameVersion5Guid()
    {
        var id = DeterministicMessageId.FromIdempotencyKey("order-service", "key-1");

        Assert.Equal(id, DeterministicMessageId.FromIdempotencyKey("order-service", "key-1"));
        Assert.Equal(5, id.Version);
        Assert.NotEqual(id, DeterministicMessageId.FromIdempotencyKey("order-service", "key-2"));
        Assert.NotEqual(id, DeterministicMessageId.FromIdempotencyKey("billing-service", "key-1"));
    }

    private MessagePublishingService CreateService(bool idempotencyEnabled = true)
    {
        var idempotencyOptions = MsOptions.Create(new IdempotencyOptions { Enabled = idempotencyEnabled });
        var store = new HybridCacheIdempotencyStore(_cacheProvider.GetRequiredService<HybridCache>(), idempotencyOptions);
        return new MessagePublishingService(_publisher.Object, store, idempotencyOptions, _timeProvider, NullLogger<MessagePublishingService>.Instance);
    }
}
