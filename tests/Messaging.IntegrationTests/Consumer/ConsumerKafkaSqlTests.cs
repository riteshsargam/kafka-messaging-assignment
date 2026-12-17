using System.Text;
using Confluent.Kafka;
using Messaging.Consumer.Worker.Kafka;
using Messaging.Consumer.Worker.Persistence;
using Messaging.Contracts;
using Messaging.IntegrationTests.Infrastructure;

namespace Messaging.IntegrationTests.Consumer;

[Collection(IntegrationTestCollection.Name)]
[Trait("Category", "Integration")]
public sealed class ConsumerKafkaSqlTests(InfrastructureFixture infrastructure) : IntegrationTestBase(infrastructure)
{
    private static readonly TimeSpan RecoveryTimeout = TimeSpan.FromSeconds(90);

    [Fact]
    public async Task ValidMessages_AreConsumedStoredWithKafkaPositionAndCommitted()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-valid");
        var startedAt = DateTime.UtcNow.AddSeconds(-1);
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);

        var published = new List<(MessagePublishedEvent Message, DeliveryResult<string?, byte[]?> Delivery)>();
        for (var i = 0; i < 3; i++)
        {
            var message = NewEvent($"valid message {i}", sender: $"sender-{i}");
            published.Add((message, await Infrastructure.ProduceEventAsync(topic, message, correlationId: $"corr-{i}")));
        }

        await WaitForRowsAsync(3);
        await WaitForNoLagAsync(group, topic);

        var rows = await Infrastructure.GetMessagesAsync();
        foreach (var (message, delivery) in published)
        {
            var row = Assert.Single(rows, r => r.MessageId == message.MessageId);
            Assert.Equal(message.Content, row.Content);
            Assert.Equal(message.Sender, row.Sender);
            Assert.Equal($"corr-{published.FindIndex(p => p.Message == message)}", row.CorrelationId);
            Assert.Equal(topic, row.KafkaTopic);
            Assert.Equal(delivery.Partition.Value, row.KafkaPartition);
            Assert.Equal(delivery.Offset.Value, row.KafkaOffset);
            Assert.Equal(message.CreatedAtUtc.UtcDateTime, row.CreatedAtUtc);
            Assert.InRange(row.ConsumedAtUtc, startedAt, DateTime.UtcNow.AddSeconds(1));
        }

        Assert.Equal(3, consumer.Metrics.Stored);
    }

    [Fact]
    public async Task PoisonMessages_GoToDeadLetterTopicWithDetailsAndLaterMessagesAreStillStored()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-poison");
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);

        const string key = "same-partition";
        var malformed = Encoding.UTF8.GetBytes("{ this is not json");
        var invalid = Encoding.UTF8.GetBytes(MessageSerializer.Serialize(NewEvent("   ")));
        await Infrastructure.ProduceAsync(topic, key, Encoding.UTF8.GetBytes(MessageSerializer.Serialize(NewEvent("before the poison"))));
        var malformedDelivery = await Infrastructure.ProduceAsync(topic, key, malformed, correlationId: "poison-corr");
        var invalidDelivery = await Infrastructure.ProduceAsync(topic, key, invalid);
        var nullDelivery = await Infrastructure.ProduceAsync(topic, key, null);
        await Infrastructure.ProduceAsync(topic, key, Encoding.UTF8.GetBytes(MessageSerializer.Serialize(NewEvent("after the poison"))));

        await WaitForRowsAsync(2);
        await WaitForNoLagAsync(group, topic);
        var deadLetters = await Infrastructure.ReadTopicAsync($"{topic}.dlt", expectedCount: 3);

        Assert.Equal(["before the poison", "after the poison"], (await Infrastructure.GetMessagesAsync()).Select(r => r.Content));
        Assert.Equal(3, deadLetters.Count);
        var malformedDeadLetter = Assert.Single(deadLetters, d => Header(d, DeadLetterHeaderNames.OriginalOffset) == malformedDelivery.Offset.Value.ToString(System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(malformed, malformedDeadLetter.Message.Value);
        Assert.Equal(key, malformedDeadLetter.Message.Key);
        Assert.Equal(topic, Header(malformedDeadLetter, DeadLetterHeaderNames.OriginalTopic));
        Assert.Equal(malformedDelivery.Partition.Value.ToString(System.Globalization.CultureInfo.InvariantCulture), Header(malformedDeadLetter, DeadLetterHeaderNames.OriginalPartition));
        Assert.Equal(group, Header(malformedDeadLetter, DeadLetterHeaderNames.ConsumerGroup));
        Assert.Equal("poison-corr", Header(malformedDeadLetter, MessageHeaderNames.CorrelationId));
        Assert.Contains("not valid JSON", Header(malformedDeadLetter, DeadLetterHeaderNames.Reason), StringComparison.Ordinal);
        Assert.Contains(deadLetters, d => Header(d, DeadLetterHeaderNames.OriginalOffset) == invalidDelivery.Offset.Value.ToString(System.Globalization.CultureInfo.InvariantCulture)
            && Header(d, DeadLetterHeaderNames.Reason)!.Contains("content is missing or blank", StringComparison.Ordinal));
        Assert.Contains(deadLetters, d => Header(d, DeadLetterHeaderNames.OriginalOffset) == nullDelivery.Offset.Value.ToString(System.Globalization.CultureInfo.InvariantCulture)
            && d.Message.Value is null);
        Assert.Equal(3, consumer.Metrics.DeadLettered);
    }

    [Fact]
    public async Task DatabaseOffline_OffsetsAreNotCommittedAndEveryMessageIsStoredAfterRecovery()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-db-down");
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await Infrastructure.ProduceEventAsync(topic, NewEvent("before the outage"));
        await WaitForRowsAsync(1);
        await WaitForNoLagAsync(group, topic);
        var committedBefore = await Infrastructure.GetCommittedOffsetsAsync(group, topic);

        await Infrastructure.SetTestDatabaseOfflineAsync();
        try
        {
            for (var i = 0; i < 5; i++)
            {
                await Infrastructure.ProduceEventAsync(topic, NewEvent($"during the outage {i}", sender: $"sender-{i}"));
            }

            await Eventually.UntilAsync(() => consumer.Metrics.TransientFailures >= 3, "the consumer has retried several times");
            var committedDuring = await Infrastructure.GetCommittedOffsetsAsync(group, topic);

            Assert.Equal(committedBefore.OrderBy(p => p.Key), committedDuring.OrderBy(p => p.Key));
            Assert.Equal(5, await Infrastructure.GetLagAsync(group, topic));
        }
        finally
        {
            await Infrastructure.SetTestDatabaseOnlineAsync();
        }

        await WaitForRowsAsync(6, RecoveryTimeout);
        await WaitForNoLagAsync(group, topic);
        Assert.Equal(6, (await Infrastructure.GetMessagesAsync()).Select(r => r.MessageId).Distinct().Count());
    }

    [Fact]
    public async Task DatabaseOutageLongerThanMaxPollInterval_ConsumerStaysInGroupAndLosesNothing()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-long-outage");
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group, new Dictionary<string, string?>
        {
            ["Kafka:SessionTimeoutMs"] = "6000",
            ["Kafka:MaxPollIntervalMs"] = "8000",
            ["Processing:RetryMaxDelayMs"] = "1000",
        });
        await Infrastructure.ProduceEventAsync(topic, NewEvent("before the outage"));
        await WaitForRowsAsync(1);

        await Infrastructure.SetTestDatabaseOfflineAsync();
        try
        {
            for (var i = 0; i < 3; i++)
            {
                await Infrastructure.ProduceEventAsync(topic, NewEvent($"during the long outage {i}"));
            }

            // Longer than max.poll.interval.ms: without polling during retries the consumer would leave the group.
            await Task.Delay(TimeSpan.FromSeconds(12));
            var description = await Infrastructure.DescribeGroupAsync(group);
            Assert.Equal(ConsumerGroupState.Stable, description.State);
            Assert.Single(description.Members);
        }
        finally
        {
            await Infrastructure.SetTestDatabaseOnlineAsync();
        }

        await WaitForRowsAsync(4, RecoveryTimeout);
        await WaitForNoLagAsync(group, topic);
        var logs = consumer.Logs.GetSnapshot();
        Assert.Single(logs, r => r.Message.StartsWith("Partitions assigned", StringComparison.Ordinal));
        Assert.DoesNotContain(logs, r => r.Message.StartsWith("Partitions lost", StringComparison.Ordinal));
    }

    [Fact]
    public async Task KafkaTemporarilyUnavailable_ConsumerReconnectsAndLosesNothing()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-kafka-down");
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        for (var i = 0; i < 3; i++)
        {
            await Infrastructure.ProduceEventAsync(topic, NewEvent($"before the broker outage {i}", sender: $"sender-{i}"));
        }

        await WaitForRowsAsync(3);

        await Infrastructure.PauseKafkaAsync();
        try
        {
            // Longer than the session timeout of the test configuration (10 s).
            await Task.Delay(TimeSpan.FromSeconds(12));
        }
        finally
        {
            await Infrastructure.UnpauseKafkaAsync();
        }

        for (var i = 0; i < 3; i++)
        {
            await Infrastructure.ProduceEventAsync(topic, NewEvent($"after the broker outage {i}", sender: $"sender-{i}"));
        }

        await WaitForRowsAsync(6, RecoveryTimeout);
        await WaitForNoLagAsync(group, topic);
        Assert.Equal(6, (await Infrastructure.GetMessagesAsync()).Select(r => r.MessageId).Distinct().Count());
    }

    [Fact]
    public async Task SameMessageDeliveredTwice_StoresOneRowAndCommitsBothOffsets()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-duplicate");
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        var message = NewEvent("delivered twice");

        await Infrastructure.ProduceEventAsync(topic, message);
        await Infrastructure.ProduceEventAsync(topic, message);
        await WaitForNoLagAsync(group, topic);

        Assert.Equal(message.MessageId, Assert.Single(await Infrastructure.GetMessagesAsync()).MessageId);
        Assert.Equal(1, consumer.Metrics.Stored);
        Assert.Equal(1, consumer.Metrics.Duplicates);
        Assert.Contains(consumer.Logs.GetSnapshot(), r => r.Message.Contains("duplicate skipped", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Restart_ResumesFromCommittedOffsetWithoutReprocessing()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-restart");
        await using (var first = await ConsumerHost.StartAsync(Infrastructure, topic, group))
        {
            for (var i = 0; i < 3; i++)
            {
                await Infrastructure.ProduceEventAsync(topic, NewEvent($"before restart {i}"));
            }

            await WaitForRowsAsync(3);
            await WaitForNoLagAsync(group, topic);
        }

        for (var i = 0; i < 2; i++)
        {
            await Infrastructure.ProduceEventAsync(topic, NewEvent($"while stopped {i}"));
        }

        Assert.Equal(2, await Infrastructure.GetLagAsync(group, topic));

        await using var second = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await WaitForRowsAsync(5);
        await WaitForNoLagAsync(group, topic);

        Assert.Equal(2, second.Metrics.Stored);
        Assert.Equal(0, second.Metrics.Duplicates);
    }

    [Fact]
    public async Task CrashAfterInsertBeforeCommit_RedeliveryIsDetectedAsDuplicate()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-crash-after-insert");
        var message = NewEvent("stored, but the offset was never committed");
        await Infrastructure.ProduceEventAsync(topic, message);

        // An instance of the group stores the message and crashes before committing its offset.
        var record = await ConsumeOnceWithoutCommitAsync(topic, group);
        await using (var context = Infrastructure.CreateDbContext())
        {
            await new MessageRepository(context).AddAsync(ToEntity(message, record), CancellationToken.None);
        }

        Assert.True((await Infrastructure.GetCommittedOffsetsAsync(group, topic)).Values.All(offset => offset < 0));

        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await WaitForNoLagAsync(group, topic);

        Assert.Equal(1, await Infrastructure.CountMessagesAsync());
        Assert.Equal(1, consumer.Metrics.Duplicates);
        Assert.Equal(0, consumer.Metrics.Stored);
    }

    [Fact]
    public async Task CrashBeforeInsert_MessageIsStoredExactlyOnceAfterRestart()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-crash-before-insert");
        var message = NewEvent("consumed, then the instance crashed");
        await Infrastructure.ProduceEventAsync(topic, message);
        await ConsumeOnceWithoutCommitAsync(topic, group);

        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await WaitForNoLagAsync(group, topic);

        Assert.Equal(message.MessageId, Assert.Single(await Infrastructure.GetMessagesAsync()).MessageId);
        Assert.Equal(1, consumer.Metrics.Stored);
    }

    [Fact]
    public async Task NewConsumerGroup_ProcessesMessagesPublishedBeforeItsFirstStart()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-earliest");
        for (var i = 0; i < 3; i++)
        {
            await Infrastructure.ProduceEventAsync(topic, NewEvent($"published before the group existed {i}"));
        }

        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);

        await WaitForRowsAsync(3);
        await WaitForNoLagAsync(group, topic);
    }

    [Fact]
    public async Task ManyMessagesAcrossPartitions_AreAllStoredWithoutLossOrDuplicates()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-many");
        var messages = Enumerable.Range(0, 200).Select(i => NewEvent($"bulk message {i}", sender: $"sender-{i % 20}")).ToList();
        await Task.WhenAll(messages.Select(m => Infrastructure.ProduceEventAsync(topic, m)));

        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await WaitForRowsAsync(200, TimeSpan.FromSeconds(60));
        await WaitForNoLagAsync(group, topic);

        var rows = await Infrastructure.GetMessagesAsync();
        Assert.Equal(messages.Select(m => m.MessageId).Order(), rows.Select(r => r.MessageId).Order());
        Assert.Equal(3, rows.Select(r => r.KafkaPartition).Distinct().Count());
    }

    [Fact]
    public async Task TwoInstancesInSameGroup_SharePartitionsStoreEveryMessageOnceAndFailOver()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-scale-out");
        await using var first = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await using var second = await ConsumerHost.StartAsync(Infrastructure, topic, group);

        var description = await Eventually.UntilAsync(
            () => Infrastructure.DescribeGroupAsync(group),
            d => d.State == ConsumerGroupState.Stable && d.Members.Count == 2 && d.Members.All(m => m.Assignment.TopicPartitions.Count > 0),
            "both instances own partitions",
            TimeSpan.FromSeconds(60));
        Assert.Equal(3, description.Members.Sum(m => m.Assignment.TopicPartitions.Count));

        for (var i = 0; i < 60; i++)
        {
            await Infrastructure.ProduceEventAsync(topic, NewEvent($"scale-out {i}", sender: $"sender-{i % 12}"));
        }

        await WaitForRowsAsync(60);
        await WaitForNoLagAsync(group, topic);
        Assert.True(first.Metrics.Stored > 0, "The first instance should have processed some partitions.");
        Assert.True(second.Metrics.Stored > 0, "The second instance should have processed some partitions.");
        Assert.Equal(60, first.Metrics.Stored + second.Metrics.Stored);

        await first.StopAsync();
        await Eventually.UntilAsync(
            () => Infrastructure.DescribeGroupAsync(group),
            d => d.State == ConsumerGroupState.Stable && d.Members.Count == 1 && d.Members[0].Assignment.TopicPartitions.Count == 3,
            "the remaining instance owns all partitions",
            TimeSpan.FromSeconds(60));

        for (var i = 0; i < 30; i++)
        {
            await Infrastructure.ProduceEventAsync(topic, NewEvent($"after failover {i}", sender: $"sender-{i % 12}"));
        }

        await WaitForRowsAsync(90);
        await WaitForNoLagAsync(group, topic);
        Assert.Equal(90, (await Infrastructure.GetMessagesAsync()).Select(r => r.MessageId).Distinct().Count());
    }

    [Fact]
    public async Task DifferentConsumerGroup_ReceivesEveryMessageIndependently()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-other-group");
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        var messages = Enumerable.Range(0, 5).Select(i => NewEvent($"for every group {i}")).ToList();
        foreach (var message in messages)
        {
            await Infrastructure.ProduceEventAsync(topic, message);
        }

        await WaitForRowsAsync(5);
        await WaitForNoLagAsync(group, topic);

        var otherGroupRecords = await Infrastructure.ReadTopicAsync(topic, expectedCount: 5);

        Assert.Equal(messages.Select(m => m.MessageId).Order(), otherGroupRecords.Select(r => MessageSerializer.Deserialize(r.Message.Value!)!.MessageId).Order());
        Assert.Equal(0, await Infrastructure.GetLagAsync(group, topic));
    }

    [Fact]
    public async Task MessagesWithSameKey_AreStoredInPublishOrder()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-ordering");
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);

        for (var i = 0; i < 20; i++)
        {
            await Infrastructure.ProduceEventAsync(topic, NewEvent($"seq-{i:00}", sender: "ordered-sender"));
        }

        await WaitForRowsAsync(20);
        var rows = await Infrastructure.GetMessagesAsync();

        Assert.Equal(Enumerable.Range(0, 20).Select(i => $"seq-{i:00}"), rows.Select(r => r.Content));
        Assert.Single(rows.Select(r => r.KafkaPartition).Distinct());
        Assert.Equal(rows.Select(r => r.KafkaOffset).Order(), rows.Select(r => r.KafkaOffset));
    }

    [Fact]
    public async Task GracefulShutdown_CommitsEverythingAndLeavesTheGroup()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-shutdown");
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        for (var i = 0; i < 5; i++)
        {
            await Infrastructure.ProduceEventAsync(topic, NewEvent($"before shutdown {i}"));
        }

        await WaitForRowsAsync(5);
        await consumer.StopAsync();

        var description = await Infrastructure.DescribeGroupAsync(group);
        Assert.Equal(ConsumerGroupState.Empty, description.State);
        Assert.Empty(description.Members);
        Assert.Equal(0, await Infrastructure.GetLagAsync(group, topic));
        Assert.Contains(consumer.Logs.GetSnapshot(), r => r.Message.Contains("left consumer group", StringComparison.Ordinal));
    }

    [Fact]
    public async Task TopicCreatedAfterConsumerStarted_IsPickedUpWithoutRestart()
    {
        var topic = UniqueName("con-late-topic");
        var group = UniqueName("group");
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);

        await Eventually.UntilAsync(
            () => consumer.Logs.GetSnapshot().Any(r => r.Message.Contains("does not exist yet", StringComparison.Ordinal)),
            "the consumer warned that the topic is missing");
        await Infrastructure.CreateTopicAsync(topic);
        await Infrastructure.ProduceEventAsync(topic, NewEvent("first message on a new topic"));

        await WaitForRowsAsync(1, TimeSpan.FromSeconds(60));
    }

    [Fact]
    public async Task DeadLetterTopicDeletedWhileRunning_IsRecreatedAndThePoisonMessageIsNotLost()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-dlt-gone");
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await Eventually.UntilAsync(() => Infrastructure.GetTopicMetadata($"{topic}.dlt") is not null, "the dead-letter topic exists");
        await Infrastructure.DeleteTopicAsync($"{topic}.dlt");

        await Infrastructure.ProduceAsync(topic, "poison", Encoding.UTF8.GetBytes("{ this is not json"));

        await Eventually.UntilAsync(
            () => Infrastructure.GetTopicMetadata($"{topic}.dlt") is not null,
            "the consumer recreated the dead-letter topic",
            TimeSpan.FromSeconds(90));
        var deadLetters = await Infrastructure.ReadTopicAsync($"{topic}.dlt", expectedCount: 1, TimeSpan.FromSeconds(90));
        Assert.Single(deadLetters);
        await WaitForNoLagAsync(group, topic);
    }

    [Fact]
    public async Task OffsetsResetToEarliest_EverythingIsReprocessedWithoutNewRows()
    {
        var (topic, group) = await NewTopicAndGroupAsync("con-reset");
        await using (var first = await ConsumerHost.StartAsync(Infrastructure, topic, group))
        {
            for (var i = 0; i < 10; i++)
            {
                await Infrastructure.ProduceEventAsync(topic, NewEvent($"reprocessed {i}", sender: $"sender-{i % 3}"));
            }

            await WaitForRowsAsync(10);
            await WaitForNoLagAsync(group, topic);
        }

        await Infrastructure.ResetOffsetsToEarliestAsync(group, topic);
        Assert.Equal(10, await Infrastructure.GetLagAsync(group, topic));

        await using var second = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await WaitForNoLagAsync(group, topic);

        Assert.Equal(10, await Infrastructure.CountMessagesAsync());
        Assert.Equal(10, second.Metrics.Duplicates);
        Assert.Equal(0, second.Metrics.Stored);
    }

    private async Task<(string Topic, string Group)> NewTopicAndGroupAsync(string prefix)
    {
        var topic = UniqueName(prefix);
        await Infrastructure.CreateTopicAsync(topic, partitions: 3);
        return (topic, UniqueName("group"));
    }

    private static MessagePublishedEvent NewEvent(string content, string sender = "order-service") => new()
    {
        MessageId = Guid.NewGuid(),
        Content = content,
        Sender = sender,
        CreatedAtUtc = DateTimeOffset.UtcNow,
    };

    private Task WaitForRowsAsync(int count, TimeSpan? timeout = null) =>
        Eventually.UntilAsync(() => Infrastructure.CountMessagesAsync(), c => c >= count, $"{count} rows are stored", timeout);

    private Task WaitForNoLagAsync(string group, string topic) =>
        Eventually.UntilAsync(() => Infrastructure.GetLagAsync(group, topic), lag => lag == 0, "every offset is committed", RecoveryTimeout);

    /// <summary>Consumes one record as a member of the group and leaves without committing (a crashed instance).</summary>
    private Task<ConsumeResult<string?, byte[]?>> ConsumeOnceWithoutCommitAsync(string topic, string group) => Task.Run(() =>
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = Infrastructure.BootstrapServers,
            GroupId = group,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        };
        using var consumer = new ConsumerBuilder<string?, byte[]?>(config).Build();
        consumer.Subscribe(topic);
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            var record = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (record is not null)
            {
                consumer.Close();
                return record;
            }
        }

        throw new TimeoutException("No message was consumed.");
    });

    private static MessageEntity ToEntity(MessagePublishedEvent message, ConsumeResult<string?, byte[]?> record) => new()
    {
        MessageId = message.MessageId,
        Content = message.Content,
        Sender = message.Sender,
        KafkaTopic = record.Topic,
        KafkaPartition = record.Partition.Value,
        KafkaOffset = record.Offset.Value,
        CreatedAtUtc = message.CreatedAtUtc.UtcDateTime,
        ConsumedAtUtc = DateTime.UtcNow,
    };

    private static string? Header(ConsumeResult<string?, byte[]?> record, string key) =>
        record.Message.Headers.TryGetLastBytes(key, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;
}
