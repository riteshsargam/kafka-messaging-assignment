using System.ComponentModel.DataAnnotations;
using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Messaging.Consumer.Worker.Options;

/// <summary>Kafka settings for the consumer (configuration section <c>Kafka</c>).</summary>
public sealed class KafkaConsumerOptions
{
    public const string SectionName = "Kafka";
    public const string TopicNamePattern = "^[a-zA-Z0-9._-]{1,249}$";
    public const string TopicNameError = "Topic names must be 1-249 characters: letters, digits, '.', '_' or '-'.";

    /// <summary>Comma-separated broker list, for example <c>localhost:29092</c>.</summary>
    [Required]
    public string BootstrapServers { get; set; } = string.Empty;

    [Required]
    public string ClientId { get; set; } = "messaging-consumer-worker";

    /// <summary>The topic written by the publisher.</summary>
    [Required]
    [RegularExpression(TopicNamePattern, ErrorMessage = TopicNameError)]
    public string Topic { get; set; } = "messages";

    /// <summary>Instances with the same group share the partitions, so each message is processed by one instance.</summary>
    [Required]
    public string GroupId { get; set; } = "messages-consumer";

    /// <summary>Where a group without committed offsets starts. Earliest also processes messages published before the first start.</summary>
    public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;

    [Range(6000, 300_000)]
    public int SessionTimeoutMs { get; set; } = 45_000;

    /// <summary>Maximum time between polls before the consumer is removed from the group.</summary>
    [Range(6000, 86_400_000)]
    public int MaxPollIntervalMs { get; set; } = 300_000;

    [Range(50, 10_000)]
    public int PollTimeoutMs { get; set; } = 1_000;

    /// <summary>Topic metadata refresh interval; a topic created after startup is picked up within this time.</summary>
    [Range(1000, 3_600_000)]
    public int TopicMetadataRefreshIntervalMs { get; set; } = 30_000;

    [Required]
    [ValidateObjectMembers]
    public DeadLetterOptions DeadLetter { get; set; } = new();
}

/// <summary>Dead-letter topic for messages that can never be stored (malformed or invalid).</summary>
public sealed class DeadLetterOptions
{
    [Required]
    [RegularExpression(KafkaConsumerOptions.TopicNamePattern, ErrorMessage = KafkaConsumerOptions.TopicNameError)]
    public string Topic { get; set; } = "messages.dlt";

    [Range(1, 1000)]
    public int Partitions { get; set; } = 1;

    [Range(1, 10)]
    public short ReplicationFactor { get; set; } = 1;

    [Range(typeof(long), "-1", "9223372036854775807")]
    public long RetentionMs { get; set; } = 1_209_600_000;

    /// <summary>Delivery timeout for dead-letter messages.</summary>
    [Range(1000, 300_000)]
    public int MessageTimeoutMs { get; set; } = 10_000;

    [Range(1000, 120_000)]
    public int AdminRequestTimeoutMs { get; set; } = 10_000;
}
