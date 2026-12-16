using Confluent.Kafka;
using Messaging.Consumer.Worker.Options;
using Microsoft.Extensions.Options;

namespace Messaging.Consumer.Worker.Kafka;

/// <summary>Receives the Kafka client callbacks; they run on the thread that calls <c>Consume</c> or <c>Close</c>.</summary>
public interface IConsumerEventsObserver
{
    void OnPartitionsAssigned(IConsumer<string?, byte[]?> consumer, IReadOnlyCollection<TopicPartition> partitions);

    void OnPartitionsRevoked(IConsumer<string?, byte[]?> consumer, IReadOnlyCollection<TopicPartitionOffset> partitions);

    void OnPartitionsLost(IConsumer<string?, byte[]?> consumer, IReadOnlyCollection<TopicPartitionOffset> partitions);

    void OnError(Error error);
}

public interface IKafkaConsumerFactory
{
    IConsumer<string?, byte[]?> Create(IConsumerEventsObserver observer);
}

/// <summary>
/// Builds the consumer. The value is consumed as raw bytes and deserialized by the application, so a malformed
/// message never fails inside the Kafka client (which would skip it) and can be dead-lettered unchanged.
/// </summary>
public sealed class KafkaConsumerFactory(IOptions<KafkaConsumerOptions> options, ILoggerFactory loggerFactory) : IKafkaConsumerFactory
{
    public IConsumer<string?, byte[]?> Create(IConsumerEventsObserver observer)
    {
        ArgumentNullException.ThrowIfNull(observer);

        var kafka = options.Value;
        var clientLogger = loggerFactory.CreateLogger("Messaging.Consumer.Worker.Kafka.Consumer");
        var config = new ConsumerConfig
        {
            BootstrapServers = kafka.BootstrapServers,
            ClientId = kafka.ClientId,
            GroupId = kafka.GroupId,
            AutoOffsetReset = kafka.AutoOffsetReset,
            // Offsets are committed manually, and only after the message was stored, duplicated or dead-lettered.
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            SessionTimeoutMs = kafka.SessionTimeoutMs,
            MaxPollIntervalMs = kafka.MaxPollIntervalMs,
            TopicMetadataRefreshIntervalMs = kafka.TopicMetadataRefreshIntervalMs,
            AllowAutoCreateTopics = false,
            EnablePartitionEof = false,
        };

        return new ConsumerBuilder<string?, byte[]?>(config)
            .SetErrorHandler((_, error) => observer.OnError(error))
            .SetLogHandler((_, message) => KafkaClientFactory.LogClientMessage(clientLogger, message))
            .SetPartitionsAssignedHandler((consumer, partitions) => observer.OnPartitionsAssigned(consumer, partitions))
            .SetPartitionsRevokedHandler((consumer, partitions) => observer.OnPartitionsRevoked(consumer, partitions))
            .SetPartitionsLostHandler((consumer, partitions) => observer.OnPartitionsLost(consumer, partitions))
            .Build();
    }
}
