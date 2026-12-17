using System.ComponentModel.DataAnnotations;
using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.Api.Options;

/// <summary>Kafka settings for the publisher (configuration section <c>Kafka</c>).</summary>
public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    /// <summary>Comma-separated broker list, for example <c>localhost:29092</c>.</summary>
    [Required]
    public string BootstrapServers { get; set; } = string.Empty;

    [Required]
    public string ClientId { get; set; } = "messaging-publisher-api";

    [Required]
    [ValidateObjectMembers]
    public KafkaTopicOptions Topic { get; set; } = new();

    [Required]
    [ValidateObjectMembers]
    public KafkaProducerOptions Producer { get; set; } = new();

    [Required]
    [ValidateObjectMembers]
    public KafkaAdminOptions Admin { get; set; } = new();
}

/// <summary>The topic the publisher writes to and the settings used when it is created.</summary>
public sealed class KafkaTopicOptions
{
    public const string NamePattern = "^[a-zA-Z0-9._-]{1,249}$";

    [Required]
    [RegularExpression(NamePattern, ErrorMessage = "The topic name must be 1-249 characters: letters, digits, '.', '_' or '-'.")]
    public string Name { get; set; } = "messages";

    /// <summary>Partition count used when the topic is created.</summary>
    [Range(1, 1000)]
    public int Partitions { get; set; } = 3;

    /// <summary>Replication factor used when the topic is created (1 for a single local broker).</summary>
    [Range(1, 10)]
    public short ReplicationFactor { get; set; } = 1;

    /// <summary>Topic <c>retention.ms</c>; -1 keeps messages forever.</summary>
    [Range(typeof(long), "-1", "9223372036854775807")]
    public long RetentionMs { get; set; } = 604_800_000;

    /// <summary>Topic <c>max.message.bytes</c>; must be at least the producer's <c>message.max.bytes</c>.</summary>
    [Range(1024, 104_857_600)]
    public int MaxMessageBytes { get; set; } = 1_048_588;

    /// <summary>Create the topic in the background when the API starts (idempotent).</summary>
    public bool CreateOnStartup { get; set; } = true;
}

/// <summary>Producer reliability and size settings.</summary>
public sealed class KafkaProducerOptions
{
    /// <summary><c>All</c> waits until every in-sync replica has the message.</summary>
    public Acks Acks { get; set; } = Acks.All;

    /// <summary>Retries never create duplicates or reorder messages within a partition.</summary>
    public bool EnableIdempotence { get; set; } = true;

    /// <summary>Delivery timeout; bounds how long an API request waits for Kafka (librdkafka default is 5 minutes).</summary>
    [Range(1000, 300_000)]
    public int MessageTimeoutMs { get; set; } = 10_000;

    [Range(1000, 300_000)]
    public int RequestTimeoutMs { get; set; } = 5_000;

    [Range(0, 1000)]
    public int LingerMs { get; set; } = 5;

    /// <summary>Producer <c>message.max.bytes</c>; larger serialized messages are rejected with 413.</summary>
    [Range(1024, 104_857_600)]
    public int MessageMaxBytes { get; set; } = 1_000_000;

    /// <summary>How long to wait for outstanding deliveries when the application stops.</summary>
    [Range(0, 60_000)]
    public int FlushTimeoutMs { get; set; } = 10_000;
}

/// <summary>Admin client settings used for topic creation and health checks.</summary>
public sealed class KafkaAdminOptions
{
    [Range(1000, 120_000)]
    public int RequestTimeoutMs { get; set; } = 10_000;

    [Range(100, 60_000)]
    public int RetryInitialDelayMs { get; set; } = 1_000;

    [Range(1000, 300_000)]
    public int RetryMaxDelayMs { get; set; } = 30_000;

    [Range(500, 30_000)]
    public int HealthCheckTimeoutMs { get; set; } = 3_000;

    /// <summary>How often the topic is verified (and recreated when missing) after it was created at startup.</summary>
    [Range(1000, 3_600_000)]
    public int TopicCheckIntervalMs { get; set; } = 30_000;
}
