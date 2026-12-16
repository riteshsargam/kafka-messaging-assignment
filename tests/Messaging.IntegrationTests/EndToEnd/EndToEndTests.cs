using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Messaging.Contracts;
using Messaging.IntegrationTests.Infrastructure;
using Microsoft.Extensions.Logging.Testing;
using Xunit.Abstractions;

namespace Messaging.IntegrationTests.EndToEnd;

/// <summary>API → Kafka → consumer → SQL Server, with the real applications and infrastructure.</summary>
[Collection(IntegrationTestCollection.Name)]
[Trait("Category", "Integration")]
public sealed class EndToEndTests(InfrastructureFixture infrastructure, ITestOutputHelper output) : IntegrationTestBase(infrastructure)
{
    private static readonly TimeSpan RecoveryTimeout = TimeSpan.FromSeconds(90);

    [Fact]
    public async Task PublishThroughApi_MessageIsStoredWithinTenSecondsAndTraceableByCorrelationId()
    {
        var (topic, group) = Names("e2e-flow");
        await using var api = await StartApiAsync(topic);
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        const string content = "End-to-end नमस्ते 👋";

        var stopwatch = Stopwatch.StartNew();
        using var response = await api.PostAsync(content, "e2e-sender", correlationId: "e2e-corr-001");
        var accepted = await ReadAcceptedAsync(response);
        var row = await Eventually.UntilAsync(
            async () => (await Infrastructure.GetMessagesAsync()).SingleOrDefault(r => r.MessageId == accepted.MessageId),
            r => r is not null,
            "the published message is stored",
            TimeSpan.FromSeconds(10));
        output.WriteLine($"API -> Kafka -> consumer -> SQL Server took {stopwatch.ElapsedMilliseconds} ms.");

        Assert.Equal(content, row!.Content);
        Assert.Equal("e2e-sender", row.Sender);
        Assert.Equal("e2e-corr-001", row.CorrelationId);
        Assert.Equal(topic, row.KafkaTopic);
        Assert.Equal(accepted.Partition, row.KafkaPartition);
        Assert.Equal(accepted.Offset, row.KafkaOffset);
        Assert.Equal("e2e-corr-001", response.Headers.GetValues("X-Correlation-ID").Single());
        Assert.Contains(consumer.Logs.GetSnapshot(), r => r.Message.StartsWith("Stored message", StringComparison.Ordinal) && ScopeValue(r, "CorrelationId") == "e2e-corr-001");
    }

    [Fact]
    public async Task MultipleMessagesThroughApi_AreAllStoredWithoutDuplicates()
    {
        var (topic, group) = Names("e2e-many");
        await using var api = await StartApiAsync(topic);
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);

        var ids = new List<Guid>();
        for (var i = 0; i < 25; i++)
        {
            using var response = await api.PostAsync($"bulk {i}", $"sender-{i % 5}");
            ids.Add((await ReadAcceptedAsync(response)).MessageId);
        }

        await WaitForRowsAsync(25);
        await WaitForNoLagAsync(group, topic);
        Assert.Equal(ids.Order(), (await Infrastructure.GetMessagesAsync()).Select(r => r.MessageId).Order());
    }

    [Fact]
    public async Task ConsumerStoppedWhileApiPublishes_PendingMessagesAreProcessedAfterRestart()
    {
        var (topic, group) = Names("e2e-pending");
        await using var api = await StartApiAsync(topic);
        await using (var first = await ConsumerHost.StartAsync(Infrastructure, topic, group))
        {
            await PostManyAsync(api, 2, "before the consumer stopped");
            await WaitForRowsAsync(2);
            await WaitForNoLagAsync(group, topic);
        }

        await PostManyAsync(api, 3, "while the consumer is stopped");
        Assert.Equal(3, await Infrastructure.GetLagAsync(group, topic));
        Assert.Equal(2, await Infrastructure.CountMessagesAsync());

        await using var second = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await WaitForRowsAsync(5);
        await WaitForNoLagAsync(group, topic);
        Assert.Equal(3, second.Metrics.Stored);
    }

    [Fact]
    public async Task DatabaseFailureDuringFlow_NoMessageIsLost()
    {
        var (topic, group) = Names("e2e-db-failure");
        await using var api = await StartApiAsync(topic);
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await PostManyAsync(api, 1, "before the database failure");
        await WaitForRowsAsync(1);

        var accepted = new List<Guid>();
        await Infrastructure.SetTestDatabaseOfflineAsync();
        try
        {
            accepted.AddRange(await PostManyAsync(api, 5, "while the database is down"));
            await Eventually.UntilAsync(() => consumer.Metrics.TransientFailures >= 3, "the consumer is retrying");
            Assert.Equal(5, await Infrastructure.GetLagAsync(group, topic));
        }
        finally
        {
            await Infrastructure.SetTestDatabaseOnlineAsync();
        }

        await WaitForRowsAsync(6, RecoveryTimeout);
        await WaitForNoLagAsync(group, topic);
        var stored = (await Infrastructure.GetMessagesAsync()).Select(r => r.MessageId).ToHashSet();
        Assert.All(accepted, id => Assert.Contains(id, stored));
    }

    [Fact]
    public async Task RestartBothApplications_NoUnintendedDuplicateRecords()
    {
        var (topic, group) = Names("e2e-restart-both");
        await using (var api = await StartApiAsync(topic))
        await using (var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group))
        {
            await PostManyAsync(api, 5, "before the restart");
            await WaitForRowsAsync(5);
            await WaitForNoLagAsync(group, topic);
        }

        await using var restartedApi = await StartApiAsync(topic);
        await using var restartedConsumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await PostManyAsync(restartedApi, 5, "after the restart");

        await WaitForRowsAsync(10);
        await WaitForNoLagAsync(group, topic);
        Assert.Equal(10, (await Infrastructure.GetMessagesAsync()).Select(r => r.MessageId).Distinct().Count());
        Assert.Equal(0, restartedConsumer.Metrics.Duplicates);
        Assert.Equal(5, restartedConsumer.Metrics.Stored);
    }

    [Fact]
    public async Task TemporaryKafkaAndDatabaseOutages_BothApplicationsRecoverWithoutLossOrDuplicates()
    {
        var (topic, group) = Names("e2e-outages");
        await using var api = await StartApiAsync(topic);
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        var accepted = new List<Guid>(await PostManyAsync(api, 2, "before the outages"));
        await WaitForRowsAsync(2);

        // Kafka outage: the API answers 503; the client retries later with the same idempotency key.
        await Infrastructure.PauseKafkaAsync();
        try
        {
            using var rejected = await api.PostAsync("sent while Kafka was down", "outage-client", idempotencyKey: "outage-request-1");
            Assert.Equal(HttpStatusCode.ServiceUnavailable, rejected.StatusCode);
        }
        finally
        {
            await Infrastructure.UnpauseKafkaAsync();
        }

        await WaitUntilHealthyAsync(api, RecoveryTimeout);
        using (var retried = await api.PostAsync("sent while Kafka was down", "outage-client", idempotencyKey: "outage-request-1"))
        {
            accepted.Add((await ReadAcceptedAsync(retried)).MessageId);
        }

        // Database outage: the API keeps accepting messages; the consumer retries until the database is back.
        await Infrastructure.SetTestDatabaseOfflineAsync();
        try
        {
            accepted.AddRange(await PostManyAsync(api, 3, "while the database is down"));
            await Eventually.UntilAsync(() => consumer.Metrics.TransientFailures >= 1, "the consumer noticed the database outage");
        }
        finally
        {
            await Infrastructure.SetTestDatabaseOnlineAsync();
        }

        accepted.AddRange(await PostManyAsync(api, 2, "after the outages"));
        await WaitForRowsAsync(accepted.Count, RecoveryTimeout);
        await WaitForNoLagAsync(group, topic);

        var rows = await Infrastructure.GetMessagesAsync();
        Assert.Equal(rows.Count, rows.Select(r => r.MessageId).Distinct().Count());
        Assert.Equal(accepted.Order(), rows.Select(r => r.MessageId).Order());
    }

    [Theory]
    [InlineData("नमस्ते दुनिया — 你好，世界 — مرحبا")]
    [InlineData("emoji 👋🏽🚀 \"quotes\" 'apostrophes' \\backslash\\ <b>html</b> & ampersand")]
    [InlineData("multi\nline\ttext\r\nwith control characters")]
    [InlineData("'); DROP TABLE dbo.Messages; --")]
    public async Task DataIntegrity_SpecialContent_IsStoredExactlyAsSent(string content)
    {
        var (topic, group) = Names("e2e-integrity");
        await using var api = await StartApiAsync(topic);
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);

        using var response = await api.PostAsync(content, "integrity-tester");
        var accepted = await ReadAcceptedAsync(response);

        await WaitForRowsAsync(1);
        var row = Assert.Single(await Infrastructure.GetMessagesAsync());
        Assert.Equal(accepted.MessageId, row.MessageId);
        Assert.Equal(content, row.Content);
    }

    [Fact]
    public async Task DataIntegrity_MaximumLengthContent_IsStoredWithoutTruncation()
    {
        var (topic, group) = Names("e2e-max-length");
        await using var api = await StartApiAsync(topic);
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        var content = string.Concat(Enumerable.Repeat("0123456789", 399)) + "👋abcdefgh";

        using var response = await api.PostAsync(content, "max-length-tester");
        await ReadAcceptedAsync(response);

        await WaitForRowsAsync(1);
        Assert.Equal(4000, content.Length);
        Assert.Equal(content, Assert.Single(await Infrastructure.GetMessagesAsync()).Content);
    }

    [Fact]
    public async Task KafkaDownWhileApiReceivesRequests_ClientRetryWithIdempotencyKeyStoresExactlyOneRow()
    {
        var (topic, group) = Names("e2e-kafka-down-api");
        await using var api = await StartApiAsync(topic);
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);

        await Infrastructure.PauseKafkaAsync();
        try
        {
            using var whileDown = await api.PostAsync("order 42 placed", "checkout", idempotencyKey: "order-42-placed");
            Assert.Equal(HttpStatusCode.ServiceUnavailable, whileDown.StatusCode);
        }
        finally
        {
            await Infrastructure.UnpauseKafkaAsync();
        }

        await WaitUntilHealthyAsync(api, RecoveryTimeout);
        using var retry = await api.PostAsync("order 42 placed", "checkout", idempotencyKey: "order-42-placed");
        var accepted = await ReadAcceptedAsync(retry);

        await WaitForRowsAsync(1);
        await WaitForNoLagAsync(group, topic);
        // The timed-out first attempt may still have reached Kafka; it carries the same MessageId, so it is a duplicate.
        Assert.Equal(accepted.MessageId, Assert.Single(await Infrastructure.GetMessagesAsync()).MessageId);
    }

    [Fact]
    public async Task ConsumerHardStoppedDuringBurst_EveryMessageIsStoredExactlyOnceAfterRestart()
    {
        var (topic, group) = Names("e2e-hard-stop");
        await Infrastructure.CreateTopicAsync(topic);
        var messages = Enumerable.Range(0, 300).Select(i => new MessagePublishedEvent
        {
            MessageId = Guid.NewGuid(),
            Content = $"burst {i}",
            Sender = $"sender-{i % 10}",
            CreatedAtUtc = DateTimeOffset.UtcNow,
        }).ToList();
        await Task.WhenAll(messages.Select(m => Infrastructure.ProduceEventAsync(topic, m)));

        var crashing = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await WaitForRowsAsync(30);
        await crashing.KillAsync();
        output.WriteLine($"Rows stored before the hard stop: {await Infrastructure.CountMessagesAsync()}");

        await using var restarted = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await WaitForRowsAsync(300, TimeSpan.FromSeconds(120));
        await WaitForNoLagAsync(group, topic);

        Assert.Equal(messages.Select(m => m.MessageId).Order(), (await Infrastructure.GetMessagesAsync()).Select(r => r.MessageId).Order());
    }

    [Fact]
    public async Task Throughput_OneThousandMessages_AreAllStoredAndMeasured()
    {
        var (topic, group) = Names("e2e-load");
        await Infrastructure.CreateTopicAsync(topic);
        var messages = Enumerable.Range(0, 1000).Select(i => new MessagePublishedEvent
        {
            MessageId = Guid.NewGuid(),
            Content = $"load {i}",
            Sender = $"sender-{i % 50}",
            CreatedAtUtc = DateTimeOffset.UtcNow,
        }).ToList();

        var produceTimer = Stopwatch.StartNew();
        await Task.WhenAll(messages.Select(m => Infrastructure.ProduceEventAsync(topic, m)));
        produceTimer.Stop();

        var consumeTimer = Stopwatch.StartNew();
        await using var consumer = await ConsumerHost.StartAsync(Infrastructure, topic, group);
        await WaitForRowsAsync(1000, TimeSpan.FromSeconds(180));
        consumeTimer.Stop();
        await WaitForNoLagAsync(group, topic);

        output.WriteLine($"Produced 1000 messages in {produceTimer.ElapsedMilliseconds} ms ({1000 / produceTimer.Elapsed.TotalSeconds:0} msg/s).");
        output.WriteLine($"Consumed and stored 1000 messages in {consumeTimer.ElapsedMilliseconds} ms ({1000 / consumeTimer.Elapsed.TotalSeconds:0} msg/s, including consumer start-up and group join).");
        Assert.Equal(1000, (await Infrastructure.GetMessagesAsync()).Select(r => r.MessageId).Distinct().Count());
    }

    private static (string Topic, string Group) Names(string prefix) => (UniqueName(prefix), UniqueName("group"));

    private async Task<PublisherApplication> StartApiAsync(string topic)
    {
        var api = new PublisherApplication(Infrastructure.BootstrapServers, topic);
        await WaitUntilHealthyAsync(api);
        return api;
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

    private static async Task<List<Guid>> PostManyAsync(PublisherApplication api, int count, string contentPrefix)
    {
        var ids = new List<Guid>();
        for (var i = 0; i < count; i++)
        {
            using var response = await api.PostAsync($"{contentPrefix} {i}", $"sender-{i % 3}");
            ids.Add((await ReadAcceptedAsync(response)).MessageId);
        }

        return ids;
    }

    private static async Task<(Guid MessageId, int Partition, long Offset)> ReadAcceptedAsync(HttpResponseMessage response)
    {
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var body = await response.Content.ReadFromJsonAsync<JsonElement>();
        return (body.GetProperty("messageId").GetGuid(), body.GetProperty("partition").GetInt32(), body.GetProperty("offset").GetInt64());
    }

    private Task WaitForRowsAsync(int count, TimeSpan? timeout = null) =>
        Eventually.UntilAsync(() => Infrastructure.CountMessagesAsync(), c => c >= count, $"{count} rows are stored", timeout);

    private Task WaitForNoLagAsync(string group, string topic) =>
        Eventually.UntilAsync(() => Infrastructure.GetLagAsync(group, topic), lag => lag == 0, "every offset is committed", RecoveryTimeout);

    private static string? ScopeValue(FakeLogRecord record, string key) =>
        record.Scopes
            .OfType<IEnumerable<KeyValuePair<string, object?>>>()
            .SelectMany(scope => scope)
            .Where(pair => pair.Key == key)
            .Select(pair => pair.Value?.ToString())
            .FirstOrDefault();
}
