namespace Messaging.Consumer.Worker.Workers;

/// <summary>Thread-safe processing counters, reported in the periodic heartbeat log.</summary>
public sealed class ConsumerMetrics
{
    private long _stored;
    private long _duplicates;
    private long _deadLettered;
    private long _transientFailures;
    private long _unexpectedFailures;
    private long _commitFailures;

    public long Stored => Interlocked.Read(ref _stored);

    public long Duplicates => Interlocked.Read(ref _duplicates);

    public long DeadLettered => Interlocked.Read(ref _deadLettered);

    public long TransientFailures => Interlocked.Read(ref _transientFailures);

    public long UnexpectedFailures => Interlocked.Read(ref _unexpectedFailures);

    public long CommitFailures => Interlocked.Read(ref _commitFailures);

    public void RecordStored() => Interlocked.Increment(ref _stored);

    public void RecordDuplicate() => Interlocked.Increment(ref _duplicates);

    public void RecordDeadLettered() => Interlocked.Increment(ref _deadLettered);

    public void RecordTransientFailure() => Interlocked.Increment(ref _transientFailures);

    public void RecordUnexpectedFailure() => Interlocked.Increment(ref _unexpectedFailures);

    public void RecordCommitFailure() => Interlocked.Increment(ref _commitFailures);

    public override string ToString() =>
        $"stored={Stored}, duplicates={Duplicates}, deadLettered={DeadLettered}, transientFailures={TransientFailures}, unexpectedFailures={UnexpectedFailures}, commitFailures={CommitFailures}";
}
