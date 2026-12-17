using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Messaging.Consumer.Worker.Persistence;
using Messaging.Contracts;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Testcontainers.Kafka;
using Testcontainers.MsSql;

namespace Messaging.IntegrationTests.Infrastructure;

/// <summary>
/// Starts Apache Kafka (KRaft mode) and SQL Server once for all integration tests and prepares the separate
/// test database with the repository's own SQL scripts, including the least-privilege application login.
/// </summary>
public sealed partial class InfrastructureFixture : IAsyncLifetime
{
    public const string KafkaImage = "apache/kafka:3.9.0";
    public const string SqlServerImage = "mcr.microsoft.com/mssql/server:2022-latest";
    public const string TestDatabase = "MessagesDb_Test";
    public const string AppLogin = "messaging_app";

    private readonly KafkaContainer _kafka = new KafkaBuilder(KafkaImage)
        .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .Build();

    private readonly MsSqlContainer _sqlServer = new MsSqlBuilder(SqlServerImage).Build();

    private IProducer<string?, byte[]?>? _producer;

    public string BootstrapServers { get; private set; } = string.Empty;

    public string MasterConnectionString { get; private set; } = string.Empty;

    /// <summary>The consumer's connection string: test database, least-privilege login.</summary>
    public string AppConnectionString { get; private set; } = string.Empty;

    /// <summary>The password of the application login; used to prove that it never appears in logs.</summary>
    public string AppLoginPassword { get; } = $"Aa1-{Convert.ToHexString(RandomNumberGenerator.GetBytes(12))}";

    private IProducer<string?, byte[]?> Producer => _producer ??= new ProducerBuilder<string?, byte[]?>(new ProducerConfig
    {
        BootstrapServers = BootstrapServers,
        Acks = Acks.All,
        EnableIdempotence = true,
    }).Build();

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_kafka.StartAsync(), _sqlServer.StartAsync());

        BootstrapServers = _kafka.GetBootstrapAddress();
        MasterConnectionString = _sqlServer.GetConnectionString();
        AppConnectionString = new SqlConnectionStringBuilder(MasterConnectionString)
        {
            InitialCatalog = TestDatabase,
            UserID = AppLogin,
            Password = AppLoginPassword,
            ConnectTimeout = 5,
        }.ConnectionString;

        await ExecuteScriptAsync("CreateDatabases.sql", "master");
        await ExecuteScriptAsync("CreateMessagesTable.sql", "MessagesDb");
        await ExecuteScriptAsync("CreateMessagesTable.sql", TestDatabase);
        await ExecuteScriptAsync("CreateAppLogin.sql", "master", new Dictionary<string, string> { ["AppLoginPassword"] = AppLoginPassword });
    }

    public async Task DisposeAsync()
    {
        _producer?.Flush(TimeSpan.FromSeconds(5));
        _producer?.Dispose();
        await _kafka.DisposeAsync();
        await _sqlServer.DisposeAsync();
    }

    // ---------------------------------------------------------------- SQL Server

    /// <summary>Admin (sa) connection to a database; pooling is off so test queries never reuse a broken connection.</summary>
    public string AdminConnectionString(string database = TestDatabase) =>
        new SqlConnectionStringBuilder(MasterConnectionString) { InitialCatalog = database, Pooling = false, ConnectTimeout = 10 }.ConnectionString;

    public MessagesDbContext CreateDbContext() =>
        new(new DbContextOptionsBuilder<MessagesDbContext>().UseSqlServer(AppConnectionString).Options);

    /// <summary>Runs a repository SQL script batch by batch (split on GO), replacing SQLCMD variables.</summary>
    public async Task ExecuteScriptAsync(string scriptFileName, string database, IReadOnlyDictionary<string, string>? variables = null)
    {
        var script = await File.ReadAllTextAsync(RepositoryPaths.DatabaseScript(scriptFileName));
        foreach (var (name, value) in variables ?? new Dictionary<string, string>())
        {
            script = script.Replace($"$({name})", value, StringComparison.Ordinal);
        }

        await using var connection = new SqlConnection(AdminConnectionString(database));
        await connection.OpenAsync();
        foreach (var batch in BatchSeparator().Split(script).Select(b => b.Trim()).Where(b => b.Length > 0))
        {
            await using var command = new SqlCommand(batch, connection) { CommandTimeout = 120 };
            await command.ExecuteNonQueryAsync();
        }
    }

    public async Task<int> ExecuteAsync(string sql, string database = TestDatabase, params SqlParameter[] parameters)
    {
        await using var connection = new SqlConnection(AdminConnectionString(database));
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 120 };
        command.Parameters.AddRange(parameters);
        return await command.ExecuteNonQueryAsync();
    }

    public async Task<T> ScalarAsync<T>(string sql, string database = TestDatabase)
    {
        await using var connection = new SqlConnection(AdminConnectionString(database));
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        return (T)(await command.ExecuteScalarAsync())!;
    }

    public async Task<List<string>> QueryStringsAsync(string sql, string database = TestDatabase)
    {
        var values = new List<string>();
        await using var connection = new SqlConnection(AdminConnectionString(database));
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            values.Add(reader.GetString(0));
        }

        return values;
    }

    public Task ResetDatabaseAsync() => ExecuteAsync("TRUNCATE TABLE dbo.Messages;");

    public Task<int> CountMessagesAsync() => ScalarAsync<int>("SELECT COUNT(*) FROM dbo.Messages;");

    public async Task<List<StoredMessage>> GetMessagesAsync()
    {
        const string sql = """
            SELECT Id, MessageId, Content, Sender, CorrelationId, KafkaTopic, KafkaPartition, KafkaOffset, CreatedAtUtc, ConsumedAtUtc
            FROM dbo.Messages ORDER BY Id;
            """;
        var messages = new List<StoredMessage>();
        await using var connection = new SqlConnection(AdminConnectionString());
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            messages.Add(new StoredMessage(
                reader.GetInt64(0),
                reader.GetGuid(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.GetString(5),
                reader.GetInt32(6),
                reader.GetInt64(7),
                DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc),
                DateTime.SpecifyKind(reader.GetDateTime(9), DateTimeKind.Utc)));
        }

        return messages;
    }

    /// <summary>Makes the test database unavailable to the consumer (connections are killed immediately).</summary>
    public Task SetTestDatabaseOfflineAsync() => ExecuteAsync($"ALTER DATABASE [{TestDatabase}] SET OFFLINE WITH ROLLBACK IMMEDIATE;", "master");

    public Task SetTestDatabaseOnlineAsync() => ExecuteAsync($"ALTER DATABASE [{TestDatabase}] SET ONLINE;", "master");

    // ---------------------------------------------------------------- Kafka

    public Task PauseKafkaAsync() => _kafka.PauseAsync();

    public Task UnpauseKafkaAsync() => _kafka.UnpauseAsync();

    public IAdminClient CreateAdminClient() => new AdminClientBuilder(new AdminClientConfig { BootstrapServers = BootstrapServers }).Build();

    public async Task CreateTopicAsync(string topic, int partitions = 3)
    {
        using var admin = CreateAdminClient();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
    }

    public async Task DeleteTopicAsync(string topic)
    {
        using var admin = CreateAdminClient();
        await admin.DeleteTopicsAsync([topic]);
    }

    public TopicMetadata? GetTopicMetadata(string topic)
    {
        using var admin = CreateAdminClient();
        var metadata = admin.GetMetadata(topic, TimeSpan.FromSeconds(10)).Topics.Find(t => t.Topic == topic);
        return metadata is null || metadata.Error.Code != ErrorCode.NoError ? null : metadata;
    }

    public Task<DeliveryResult<string?, byte[]?>> ProduceAsync(string topic, string? key, byte[]? value, string? correlationId = null)
    {
        var headers = new Headers();
        if (correlationId is not null)
        {
            headers.Add(MessageHeaderNames.CorrelationId, Encoding.UTF8.GetBytes(correlationId));
        }

        return Producer.ProduceAsync(topic, new Message<string?, byte[]?> { Key = key, Value = value, Headers = headers });
    }

    public Task<DeliveryResult<string?, byte[]?>> ProduceEventAsync(string topic, MessagePublishedEvent message, string? correlationId = null) =>
        ProduceAsync(topic, message.Sender, Encoding.UTF8.GetBytes(MessageSerializer.Serialize(message)), correlationId);

    /// <summary>Reads a topic from the beginning with a throw-away consumer group.</summary>
    public Task<List<ConsumeResult<string?, byte[]?>>> ReadTopicAsync(string topic, int expectedCount, TimeSpan? timeout = null) => Task.Run(() =>
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = BootstrapServers,
            GroupId = $"reader-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        };
        using var consumer = new ConsumerBuilder<string?, byte[]?>(config).Build();
        consumer.Subscribe(topic);
        var records = new List<ConsumeResult<string?, byte[]?>>();
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
        while (records.Count < expectedCount && DateTime.UtcNow < deadline)
        {
            var record = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (record is not null)
            {
                records.Add(record);
            }
        }

        consumer.Close();
        return records;
    });

    /// <summary>Committed offset per partition (the next offset the group will read; -1001 when nothing is committed).</summary>
    public async Task<Dictionary<int, long>> GetCommittedOffsetsAsync(string groupId, string topic)
    {
        using var admin = CreateAdminClient();
        var partitions = admin.GetMetadata(topic, TimeSpan.FromSeconds(10)).Topics.Single().Partitions
            .Select(p => new TopicPartition(topic, p.PartitionId))
            .ToList();
        var results = await admin.ListConsumerGroupOffsetsAsync([new ConsumerGroupTopicPartitions(groupId, partitions)]);
        return results.Single().Partitions.ToDictionary(p => p.Partition.Value, p => p.Offset.Value);
    }

    public Dictionary<int, long> GetHighWatermarks(string topic)
    {
        using var admin = CreateAdminClient();
        var partitions = admin.GetMetadata(topic, TimeSpan.FromSeconds(10)).Topics.Single().Partitions.Select(p => p.PartitionId).ToList();
        using var consumer = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = BootstrapServers, GroupId = "watermarks" }).Build();
        return partitions.ToDictionary(p => p, p => consumer.QueryWatermarkOffsets(new TopicPartition(topic, p), TimeSpan.FromSeconds(10)).High.Value);
    }

    /// <summary>Consumer lag: messages on the topic that the group has not committed yet.</summary>
    public async Task<long> GetLagAsync(string groupId, string topic)
    {
        var committed = await GetCommittedOffsetsAsync(groupId, topic);
        return GetHighWatermarks(topic).Sum(high => high.Value - Math.Max(0, committed.GetValueOrDefault(high.Key, 0)));
    }

    public async Task<ConsumerGroupDescription> DescribeGroupAsync(string groupId)
    {
        using var admin = CreateAdminClient();
        var result = await admin.DescribeConsumerGroupsAsync([groupId], new DescribeConsumerGroupsOptions { RequestTimeout = TimeSpan.FromSeconds(10) });
        return result.ConsumerGroupDescriptions.Single();
    }

    /// <summary>Equivalent of kafka-consumer-groups --reset-offsets --to-earliest (the group must be empty).</summary>
    public async Task ResetOffsetsToEarliestAsync(string groupId, string topic)
    {
        using var admin = CreateAdminClient();
        var offsets = admin.GetMetadata(topic, TimeSpan.FromSeconds(10)).Topics.Single().Partitions
            .Select(p => new TopicPartitionOffset(topic, p.PartitionId, 0))
            .ToList();
        await admin.AlterConsumerGroupOffsetsAsync([new ConsumerGroupTopicPartitionOffsets(groupId, offsets)]);
    }

    [GeneratedRegex(@"^\s*GO\s*$", RegexOptions.Multiline | RegexOptions.IgnoreCase)]
    private static partial Regex BatchSeparator();
}
