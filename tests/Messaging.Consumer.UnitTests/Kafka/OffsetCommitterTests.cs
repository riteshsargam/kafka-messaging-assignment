using Confluent.Kafka;
using Messaging.Consumer.UnitTests.Infrastructure;
using Messaging.Consumer.Worker.Kafka;
using Messaging.Consumer.Worker.Workers;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Messaging.Consumer.UnitTests.Kafka;

public sealed class OffsetCommitterTests
{
    private readonly Mock<IConsumer<string?, byte[]?>> _consumer = new();
    private readonly ConsumerMetrics _metrics = new();
    private readonly OffsetCommitter _committer;

    public OffsetCommitterTests()
    {
        _committer = new OffsetCommitter(_metrics, NullLogger<OffsetCommitter>.Instance);
    }

    [Fact]
    public void Commit_Success_CommitsNextOffsetToRead()
    {
        var committed = _committer.Commit(_consumer.Object, TestRecords.Result(null, offset: 9, partition: 2));

        Assert.True(committed);
        _consumer.Verify(c => c.Commit(It.Is<IEnumerable<TopicPartitionOffset>>(o =>
            o.Single().Topic == TestRecords.Topic && o.Single().Partition.Value == 2 && o.Single().Offset.Value == 10)));
        Assert.Equal(0, _committer.PendingCount);
    }

    [Fact]
    public void Commit_Failure_ReturnsFalseAndKeepsOffsetPending()
    {
        _consumer.Setup(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>())).Throws(new KafkaException(ErrorCode.RebalanceInProgress));

        var committed = _committer.Commit(_consumer.Object, TestRecords.Result(null, offset: 9));

        Assert.False(committed);
        Assert.Equal(1, _committer.PendingCount);
        Assert.Equal(1, _metrics.CommitFailures);
    }

    [Fact]
    public void Commit_SuccessAfterEarlierFailureOnSamePartition_ClearsPendingOffset()
    {
        _consumer.SetupSequence(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()))
            .Throws(new KafkaException(ErrorCode.RebalanceInProgress))
            .Pass();

        _committer.Commit(_consumer.Object, TestRecords.Result(null, offset: 9));
        _committer.Commit(_consumer.Object, TestRecords.Result(null, offset: 10));

        Assert.Equal(0, _committer.PendingCount);
    }

    [Fact]
    public void CommitPending_RevokedPartitions_CommitsOnlyThoseOffsets()
    {
        _consumer.SetupSequence(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()))
            .Throws(new KafkaException(ErrorCode.RebalanceInProgress))
            .Throws(new KafkaException(ErrorCode.RebalanceInProgress))
            .Pass();
        _committer.Commit(_consumer.Object, TestRecords.Result(null, offset: 5, partition: 0));
        _committer.Commit(_consumer.Object, TestRecords.Result(null, offset: 7, partition: 1));

        _committer.CommitPending(_consumer.Object, [new TopicPartition(TestRecords.Topic, 1)]);

        _consumer.Verify(c => c.Commit(It.Is<IEnumerable<TopicPartitionOffset>>(o =>
            o.Count() == 1 && o.Single().Partition.Value == 1 && o.Single().Offset.Value == 8)));
        Assert.Equal(1, _committer.PendingCount);
    }

    [Fact]
    public void DiscardPending_LostPartitions_ForgetsTheirOffsets()
    {
        _consumer.Setup(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>())).Throws(new KafkaException(ErrorCode.RebalanceInProgress));
        _committer.Commit(_consumer.Object, TestRecords.Result(null, offset: 5, partition: 0));

        _committer.DiscardPending([new TopicPartition(TestRecords.Topic, 0)]);

        Assert.Equal(0, _committer.PendingCount);
    }

    [Fact]
    public void CommitPending_NothingPending_DoesNotCallKafka()
    {
        _committer.CommitPending(_consumer.Object);

        _consumer.Verify(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()), Times.Never);
    }
}
