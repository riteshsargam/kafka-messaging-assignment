using System.Globalization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Messaging.Publisher.Api.Options;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.Api.Kafka;

public enum TopicProvisioningResult
{
    Created,
    AlreadyExists,
}

/// <summary>Creates the publisher topic with the configured settings. Safe to call repeatedly.</summary>
public sealed class KafkaTopicManager(IAdminClient adminClient, IOptions<KafkaOptions> options, ILogger<KafkaTopicManager> logger)
{
    /// <exception cref="KafkaException">Kafka is unreachable or rejected the request.</exception>
    /// <param name="isRecheck">True for the periodic verification; an existing topic is then only logged at debug level.</param>
    public async Task<TopicProvisioningResult> EnsureTopicExistsAsync(bool isRecheck = false)
    {
        var kafka = options.Value;
        var topic = kafka.Topic;
        var specification = new TopicSpecification
        {
            Name = topic.Name,
            NumPartitions = topic.Partitions,
            ReplicationFactor = topic.ReplicationFactor,
            Configs = new Dictionary<string, string>
            {
                ["retention.ms"] = topic.RetentionMs.ToString(CultureInfo.InvariantCulture),
                ["max.message.bytes"] = topic.MaxMessageBytes.ToString(CultureInfo.InvariantCulture),
            },
        };

        try
        {
            await adminClient.CreateTopicsAsync(
                [specification],
                new CreateTopicsOptions { RequestTimeout = TimeSpan.FromMilliseconds(kafka.Admin.RequestTimeoutMs) });

            logger.LogInformation(
                "Created Kafka topic {KafkaTopic} with {Partitions} partitions, replication factor {ReplicationFactor} and retention.ms {RetentionMs}",
                topic.Name,
                topic.Partitions,
                topic.ReplicationFactor,
                topic.RetentionMs);

            return TopicProvisioningResult.Created;
        }
        catch (CreateTopicsException ex) when (ex.Results.TrueForAll(r => r.Error.Code is ErrorCode.NoError or ErrorCode.TopicAlreadyExists))
        {
            if (isRecheck)
            {
                logger.LogDebug("Kafka topic {KafkaTopic} still exists", topic.Name);
                return TopicProvisioningResult.AlreadyExists;
            }

            var actualPartitions = GetPartitionCount(topic.Name, TimeSpan.FromMilliseconds(kafka.Admin.RequestTimeoutMs));
            if (actualPartitions is not null && actualPartitions != topic.Partitions)
            {
                logger.LogWarning(
                    "Kafka topic {KafkaTopic} already exists with {ActualPartitions} partitions but {Partitions} are configured; existing topics are not changed",
                    topic.Name,
                    actualPartitions,
                    topic.Partitions);
            }
            else
            {
                logger.LogInformation("Kafka topic {KafkaTopic} already exists with {Partitions} partitions", topic.Name, actualPartitions ?? topic.Partitions);
            }

            return TopicProvisioningResult.AlreadyExists;
        }
    }

    private int? GetPartitionCount(string topicName, TimeSpan timeout)
    {
        var metadata = adminClient.GetMetadata(topicName, timeout);
        var topic = metadata.Topics.Find(t => t.Topic == topicName);
        return topic is null || topic.Error.Code != ErrorCode.NoError ? null : topic.Partitions.Count;
    }
}
