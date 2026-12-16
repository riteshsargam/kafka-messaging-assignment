using System.Globalization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Messaging.Consumer.Worker.Options;
using Microsoft.Extensions.Options;

namespace Messaging.Consumer.Worker.Kafka;

public interface IDeadLetterTopicInitializer
{
    /// <exception cref="KafkaException">Kafka is unreachable or rejected the request.</exception>
    Task EnsureTopicExistsAsync(CancellationToken cancellationToken);
}

/// <summary>Creates the dead-letter topic (idempotent). Automatic topic creation is disabled on the broker.</summary>
public sealed class DeadLetterTopicInitializer(
    IOptions<KafkaConsumerOptions> options,
    ILoggerFactory loggerFactory,
    ILogger<DeadLetterTopicInitializer> logger) : IDeadLetterTopicInitializer
{
    public async Task EnsureTopicExistsAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var kafka = options.Value;
        var deadLetter = kafka.DeadLetter;
        using var adminClient = KafkaClientFactory.CreateAdminClient(kafka, loggerFactory.CreateLogger("Messaging.Consumer.Worker.Kafka.Admin"));

        var specification = new TopicSpecification
        {
            Name = deadLetter.Topic,
            NumPartitions = deadLetter.Partitions,
            ReplicationFactor = deadLetter.ReplicationFactor,
            Configs = new Dictionary<string, string> { ["retention.ms"] = deadLetter.RetentionMs.ToString(CultureInfo.InvariantCulture) },
        };

        try
        {
            await adminClient.CreateTopicsAsync(
                [specification],
                new CreateTopicsOptions { RequestTimeout = TimeSpan.FromMilliseconds(deadLetter.AdminRequestTimeoutMs) });
            logger.LogInformation("Created dead-letter topic {DeadLetterTopic} with {Partitions} partition(s)", deadLetter.Topic, deadLetter.Partitions);
        }
        catch (CreateTopicsException ex) when (ex.Results.TrueForAll(r => r.Error.Code is ErrorCode.NoError or ErrorCode.TopicAlreadyExists))
        {
            logger.LogInformation("Dead-letter topic {DeadLetterTopic} already exists", deadLetter.Topic);
        }
    }
}
