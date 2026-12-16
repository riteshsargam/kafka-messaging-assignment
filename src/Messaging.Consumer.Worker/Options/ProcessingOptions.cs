using System.ComponentModel.DataAnnotations;

namespace Messaging.Consumer.Worker.Options;

/// <summary>Retry and housekeeping settings for message processing (configuration section <c>Processing</c>).</summary>
public sealed class ProcessingOptions
{
    public const string SectionName = "Processing";

    /// <summary>Attempts for unexpected (unclassified) errors before the message is dead-lettered.</summary>
    [Range(1, 100)]
    public int MaxAttemptsForUnexpectedErrors { get; set; } = 3;

    [Range(10, 60_000)]
    public int RetryInitialDelayMs { get; set; } = 500;

    /// <summary>Upper bound for one retry delay; must stay below <c>Kafka:MaxPollIntervalMs</c> to keep the group membership.</summary>
    [Range(100, 120_000)]
    public int RetryMaxDelayMs { get; set; } = 30_000;

    /// <summary>Random spread (±) applied to each delay so that instances do not retry in lockstep.</summary>
    [Range(0.0, 1.0)]
    public double RetryJitterFactor { get; set; } = 0.2;

    /// <summary>How often a heartbeat with counters and consumer lag is logged.</summary>
    [Range(1, 3600)]
    public int HeartbeatIntervalSeconds { get; set; } = 60;

    /// <summary>Delay before the Kafka consumer is recreated after a fatal error.</summary>
    [Range(100, 60_000)]
    public int ConsumerRecreateDelayMs { get; set; } = 5_000;
}
