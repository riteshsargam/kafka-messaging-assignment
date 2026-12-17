using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Messaging.Contracts;
using Messaging.IntegrationTests.Infrastructure;
using Messaging.Publisher.Api.Kafka;
using Microsoft.Extensions.DependencyInjection;

namespace Messaging.IntegrationTests.Publisher;

[Collection(IntegrationTestCollection.Name)]
[Trait("Category", "Integration")]
public sealed class PublisherKafkaTests(InfrastructureFixture infrastructure) : IntegrationTestBase(infrastructure)
{
    [Fact]
    public async Task Startup_NewTopic_IsCreatedWithConfiguredPartitionsReplicationAndRetention()
    {
        var topic = UniqueName("pub-topic");
        await using var api = new PublisherApplication(Infrastructure.BootstrapServers, topic);
        using var client = api.CreateClient();

        var metadata = await Eventually.UntilAsync(() => Task.FromResult(Infrastructure.GetTopicMetadata(topic)), m => m is not null, "the topic exists");

        Assert.Equal(3, metadata!.Partitions.Count);
        Assert.All(metadata.Partitions, p => Assert.Single(p.Replicas));
        using var admin = Infrastructure.CreateAdminClient();
        var configs = await admin.DescribeConfigsAsync([new ConfigResource { Type = ResourceType.Topic, Name = topic }]);
        Assert.Equal("3600000", configs.Single().Entries["retention.ms"].Value);
        Assert.Equal("1048588", configs.Single().Entries["max.message.bytes"].Value);
    }

    [Fact]
    public async Task Startup_TopicAlreadyExists_IsTreatedAsSuccess()
    {
        var topic = UniqueName("pub-existing");
        await Infrastructure.CreateTopicAsync(topic, partitions: 3);
        await using var api = new PublisherApplication(Infrastructure.BootstrapServers, topic);
        using var client = api.CreateClient();

        var result = await api.Services.GetRequiredService<KafkaTopicManager>().EnsureTopicExistsAsync();

        Assert.Equal(TopicProvisioningResult.AlreadyExists, result);
        using var health = await client.GetAsync("/health");
        Assert.Equal(HttpStatusCode.OK, health.StatusCode);
    }

    [Fact]
    public async Task PostMessages_RealKafka_AreWrittenToConfiguredTopicWithKeyHeadersAndContractPayload()
    {
        var topic = UniqueName("pub-flow");
        await using var api = new PublisherApplication(Infrastructure.BootstrapServers, topic);
        await WaitUntilHealthyAsync(api);

        var responses = new List<(Guid MessageId, int Partition, long Offset, string CorrelationId, string Sender, string Content)>();
        for (var i = 0; i < 5; i++)
        {
            var sender = i % 2 == 0 ? "order-service" : "billing-service";
            var correlationId = $"pub-corr-{i}";
            using var response = await api.PostAsync($"message {i} नमस्ते", sender, correlationId);
            Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
            var body = await response.Content.ReadFromJsonAsync<JsonElement>();
            Assert.Equal(topic, body.GetProperty("topic").GetString());
            responses.Add((body.GetProperty("messageId").GetGuid(), body.GetProperty("partition").GetInt32(), body.GetProperty("offset").GetInt64(), correlationId, sender, $"message {i} नमस्ते"));
        }

        var records = await Infrastructure.ReadTopicAsync(topic, expectedCount: 5);

        Assert.Equal(5, records.Count);
        foreach (var expected in responses)
        {
            var record = Assert.Single(records, r => r.Partition.Value == expected.Partition && r.Offset.Value == expected.Offset);
            var message = MessageSerializer.Deserialize(record.Message.Value!)!;
            Assert.Equal(expected.MessageId, message.MessageId);
            Assert.Equal(expected.Content, message.Content);
            Assert.Equal(expected.Sender, record.Message.Key);
            Assert.Equal(expected.CorrelationId, Header(record, MessageHeaderNames.CorrelationId));
            Assert.Equal(expected.MessageId.ToString(), Header(record, MessageHeaderNames.MessageId));
        }
    }

    [Fact]
    public async Task TopicDeletedWhileRunning_IsRecreatedAndPublishingRecoversWithoutRestart()
    {
        var topic = UniqueName("pub-recreate");
        await using var api = new PublisherApplication(
            Infrastructure.BootstrapServers,
            topic,
            new Dictionary<string, string?> { ["Kafka:Admin:TopicCheckIntervalMs"] = "1000" });
        await WaitUntilHealthyAsync(api);
        await Infrastructure.DeleteTopicAsync(topic);

        await Eventually.UntilAsync(
            async () =>
            {
                using var response = await api.PostAsync("after the topic was deleted", "order-service");
                return response.StatusCode;
            },
            status => status == HttpStatusCode.Accepted,
            "the publisher recreated the deleted topic and accepts messages again",
            TimeSpan.FromSeconds(60));
    }

    [Fact]
    public async Task PostMessages_SameSender_AlwaysLandOnTheSamePartitionWhileSendersSpread()
    {
        var topic = UniqueName("pub-partitioning");
        await using var api = new PublisherApplication(Infrastructure.BootstrapServers, topic);
        await WaitUntilHealthyAsync(api);

        var sameSenderPartitions = new HashSet<int>();
        for (var i = 0; i < 10; i++)
        {
            sameSenderPartitions.Add(await PostAndGetPartitionAsync(api, "order-service"));
        }

        var manySenderPartitions = new HashSet<int>();
        for (var i = 0; i < 30; i++)
        {
            manySenderPartitions.Add(await PostAndGetPartitionAsync(api, $"sender-{i}"));
        }

        Assert.Single(sameSenderPartitions);
        Assert.True(manySenderPartitions.Count > 1, "Different keys should be spread over several partitions.");
    }

    [Fact]
    public async Task PostMessages_FiftyConcurrentRequests_AllAcceptedAndWrittenOnce()
    {
        var topic = UniqueName("pub-concurrent");
        await using var api = new PublisherApplication(Infrastructure.BootstrapServers, topic);
        await WaitUntilHealthyAsync(api);
        using var client = api.CreateClient();

        var responses = await Task.WhenAll(Enumerable.Range(0, 50).Select(i =>
            client.PostAsync(PublisherApplication.Endpoint, JsonContent.Create(new { content = $"concurrent {i}", sender = $"sender-{i % 5}" }))));
        var ids = new List<Guid>();
        foreach (var response in responses)
        {
            Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
            ids.Add((await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("messageId").GetGuid());
            response.Dispose();
        }

        var records = await Infrastructure.ReadTopicAsync(topic, expectedCount: 50);
        Assert.Equal(50, ids.Distinct().Count());
        Assert.Equal(50, records.Count);
        Assert.Equal(ids.Order(), records.Select(r => MessageSerializer.Deserialize(r.Message.Value!)!.MessageId).Order());
    }

    [Fact]
    public async Task PostMessage_BrokerUnreachable_Returns503WithinTheDeliveryTimeoutAndApiStaysResponsive()
    {
        await using var api = new PublisherApplication("127.0.0.1:1", UniqueName("pub-unreachable"), new Dictionary<string, string?>
        {
            ["Kafka:Producer:MessageTimeoutMs"] = "3000",
            ["Kafka:Producer:RequestTimeoutMs"] = "2000",
        });
        using var client = api.CreateClient();

        var stopwatch = Stopwatch.StartNew();
        using var first = await api.PostAsync("hello", "order-service");
        var elapsed = stopwatch.Elapsed;
        using var second = await api.PostAsync("hello again", "order-service");
        using var health = await client.GetAsync("/health");

        Assert.Equal(HttpStatusCode.ServiceUnavailable, first.StatusCode);
        Assert.InRange(elapsed, TimeSpan.Zero, TimeSpan.FromSeconds(10));
        Assert.Equal(HttpStatusCode.ServiceUnavailable, second.StatusCode);
        Assert.Equal(HttpStatusCode.ServiceUnavailable, health.StatusCode);
        var problem = await first.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("Message broker unavailable", problem.GetProperty("title").GetString());
    }

    [Fact]
    public async Task Startup_WhileKafkaIsDown_ApiStartsAndRecoversWithoutRestart()
    {
        var topic = UniqueName("pub-recovery");
        await using var api = new PublisherApplication(Infrastructure.BootstrapServers, topic, new Dictionary<string, string?> { ["Kafka:Producer:MessageTimeoutMs"] = "3000" });

        await Infrastructure.PauseKafkaAsync();
        try
        {
            // The host starts here, while the broker does not respond.
            using var client = api.CreateClient();
            using var whileDown = await api.PostAsync("published while Kafka is down", "order-service");
            using var healthWhileDown = await client.GetAsync("/health");

            Assert.Equal(HttpStatusCode.ServiceUnavailable, whileDown.StatusCode);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, healthWhileDown.StatusCode);
        }
        finally
        {
            await Infrastructure.UnpauseKafkaAsync();
        }

        await WaitUntilHealthyAsync(api, TimeSpan.FromSeconds(60));
        using var afterRecovery = await api.PostAsync("published after recovery", "order-service");
        Assert.Equal(HttpStatusCode.Accepted, afterRecovery.StatusCode);
    }

    private static async Task<int> PostAndGetPartitionAsync(PublisherApplication api, string sender)
    {
        using var response = await api.PostAsync("partitioning", sender);
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("partition").GetInt32();
    }

    private static async Task WaitUntilHealthyAsync(PublisherApplication api, TimeSpan? timeout = null)
    {
        using var client = api.CreateClient();
        await Eventually.UntilAsync(
            async () =>
            {
                using var response = await client.GetAsync("/health");
                return response.StatusCode == HttpStatusCode.OK;
            },
            "the API reports Kafka and its topic as healthy",
            timeout);
    }

    private static string? Header(ConsumeResult<string?, byte[]?> record, string key) =>
        record.Message.Headers.TryGetLastBytes(key, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;
}
