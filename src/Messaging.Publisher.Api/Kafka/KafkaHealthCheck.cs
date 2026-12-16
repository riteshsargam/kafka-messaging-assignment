using Confluent.Kafka;
using Messaging.Publisher.Api.Options;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.Api.Kafka;

/// <summary>Healthy when the broker is reachable and the configured topic exists.</summary>
public sealed class KafkaHealthCheck(IAdminClient adminClient, IOptions<KafkaOptions> options) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var kafka = options.Value;
        var topicName = kafka.Topic.Name;
        var timeout = TimeSpan.FromMilliseconds(kafka.Admin.HealthCheckTimeoutMs);

        try
        {
            // GetMetadata is synchronous; keep it off the request thread.
            var metadata = await Task.Run(() => adminClient.GetMetadata(topicName, timeout), cancellationToken);
            var topic = metadata.Topics.Find(t => t.Topic == topicName);

            if (topic is null || topic.Error.Code != ErrorCode.NoError)
            {
                return HealthCheckResult.Unhealthy($"Kafka is reachable but topic '{topicName}' is not available: {topic?.Error.Reason ?? "not found"}.");
            }

            return HealthCheckResult.Healthy(
                $"Kafka is reachable; topic '{topicName}' has {topic.Partitions.Count} partitions.",
                new Dictionary<string, object> { ["brokers"] = metadata.Brokers.Count, ["partitions"] = topic.Partitions.Count });
        }
        catch (KafkaException ex)
        {
            return HealthCheckResult.Unhealthy($"Kafka is unreachable: {ex.Error.Reason}.");
        }
    }
}
