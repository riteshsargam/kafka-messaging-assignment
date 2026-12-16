using Confluent.Kafka;
using Messaging.Consumer.Worker.Workers;

namespace Messaging.Consumer.Worker.Kafka;

public interface IOffsetCommitter
{
    int PendingCount { get; }

    /// <summary>Synchronously commits the offset after <paramref name="result"/> (its offset + 1).</summary>
    /// <returns>False when the commit failed; the offset is then kept and retried on rebalance or shutdown.</returns>
    bool Commit(IConsumer<string?, byte[]?> consumer, ConsumeResult<string?, byte[]?> result);

    /// <summary>Retries offsets whose commit failed earlier (all partitions, or only the given ones).</summary>
    void CommitPending(IConsumer<string?, byte[]?> consumer, IEnumerable<TopicPartition>? partitions = null);

    /// <summary>Forgets pending offsets of partitions that were lost; they can no longer be committed.</summary>
    void DiscardPending(IEnumerable<TopicPartition> partitions);

    void Reset();
}

/// <summary>
/// Commits processed offsets. A failed commit is not fatal: the message may be delivered again, and the
/// idempotent insert turns the redelivery into a duplicate instead of a second row.
/// </summary>
public sealed class OffsetCommitter(ConsumerMetrics metrics, ILogger<OffsetCommitter> logger) : IOffsetCommitter
{
    private readonly Dictionary<TopicPartition, TopicPartitionOffset> _pending = [];
    private readonly Lock _gate = new();

    public int PendingCount
    {
        get
        {
            lock (_gate)
            {
                return _pending.Count;
            }
        }
    }

    public bool Commit(IConsumer<string?, byte[]?> consumer, ConsumeResult<string?, byte[]?> result)
    {
        ArgumentNullException.ThrowIfNull(consumer);
        ArgumentNullException.ThrowIfNull(result);

        // The committed offset is the next offset to read.
        var next = new TopicPartitionOffset(result.TopicPartition, new Offset(result.Offset.Value + 1));
        try
        {
            consumer.Commit([next]);
            lock (_gate)
            {
                _pending.Remove(result.TopicPartition);
            }

            logger.LogDebug("Committed offset {CommittedOffset} for {KafkaTopic}[{KafkaPartition}]", next.Offset.Value, next.Topic, next.Partition.Value);
            return true;
        }
        catch (KafkaException ex)
        {
            lock (_gate)
            {
                _pending[result.TopicPartition] = next;
            }

            metrics.RecordCommitFailure();
            logger.LogWarning(
                "Offset commit failed for {KafkaTopic}[{KafkaPartition}] at offset {CommittedOffset}: {KafkaError}. It is retried on rebalance or shutdown; if the message is redelivered it is detected as a duplicate",
                next.Topic,
                next.Partition.Value,
                next.Offset.Value,
                ex.Error.Reason);
            return false;
        }
    }

    public void CommitPending(IConsumer<string?, byte[]?> consumer, IEnumerable<TopicPartition>? partitions = null)
    {
        ArgumentNullException.ThrowIfNull(consumer);

        List<TopicPartitionOffset> offsets;
        lock (_gate)
        {
            var filter = partitions is null ? null : new HashSet<TopicPartition>(partitions);
            offsets = _pending.Values.Where(o => filter is null || filter.Contains(o.TopicPartition)).ToList();
        }

        if (offsets.Count == 0)
        {
            return;
        }

        try
        {
            consumer.Commit(offsets);
            lock (_gate)
            {
                foreach (var offset in offsets)
                {
                    _pending.Remove(offset.TopicPartition);
                }
            }

            logger.LogInformation("Committed {PendingOffsetCount} pending offset(s)", offsets.Count);
        }
        catch (KafkaException ex)
        {
            logger.LogWarning(
                "Could not commit {PendingOffsetCount} pending offset(s): {KafkaError}. Those messages may be redelivered and are then detected as duplicates",
                offsets.Count,
                ex.Error.Reason);
        }
    }

    public void DiscardPending(IEnumerable<TopicPartition> partitions)
    {
        ArgumentNullException.ThrowIfNull(partitions);
        lock (_gate)
        {
            foreach (var partition in partitions)
            {
                _pending.Remove(partition);
            }
        }
    }

    public void Reset()
    {
        lock (_gate)
        {
            _pending.Clear();
        }
    }
}
