using Messaging.Consumer.Worker.Persistence;
using Messaging.IntegrationTests.Infrastructure;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;

namespace Messaging.IntegrationTests.Database;

[Collection(IntegrationTestCollection.Name)]
[Trait("Category", "Integration")]
public sealed class MessagesTableTests(InfrastructureFixture infrastructure) : IntegrationTestBase(infrastructure)
{
    private static readonly string[] ExpectedSchemaObjects =
    [
        "PK_Messages",
        "UQ_Messages_MessageId",
        "DF_Messages_ConsumedAtUtc",
        "CK_Messages_Content_NotBlank",
        "CK_Messages_Sender_NotBlank",
        "CK_Messages_KafkaTopic_NotBlank",
        "CK_Messages_KafkaPartition_NonNegative",
        "CK_Messages_KafkaOffset_NonNegative",
        "IX_Messages_CreatedAtUtc",
        "IX_Messages_KafkaPosition",
    ];

    [Fact]
    public async Task Repository_NewMessage_InsertsOneRowWithAllColumns()
    {
        var entity = NewEntity(correlationId: "corr-db-01");

        var result = await AddAsync(entity);

        Assert.Equal(SaveResult.Inserted, result);
        var row = Assert.Single(await Infrastructure.GetMessagesAsync());
        Assert.Equal(entity.MessageId, row.MessageId);
        Assert.Equal(entity.Content, row.Content);
        Assert.Equal(entity.Sender, row.Sender);
        Assert.Equal("corr-db-01", row.CorrelationId);
        Assert.Equal(entity.KafkaTopic, row.KafkaTopic);
        Assert.Equal(entity.KafkaPartition, row.KafkaPartition);
        Assert.Equal(entity.KafkaOffset, row.KafkaOffset);
        Assert.Equal(entity.CreatedAtUtc, row.CreatedAtUtc);
        Assert.Equal(entity.ConsumedAtUtc, row.ConsumedAtUtc);
        Assert.True(row.Id > 0);
    }

    [Fact]
    public async Task Repository_SameMessageIdTwice_StoresOneRowAndReportsDuplicate()
    {
        var messageId = Guid.NewGuid();

        var first = await AddAsync(NewEntity(messageId));
        var second = await AddAsync(NewEntity(messageId, content: "a redelivered copy"));

        Assert.Equal(SaveResult.Inserted, first);
        Assert.Equal(SaveResult.Duplicate, second);
        Assert.Equal("Order 1234 has been placed", Assert.Single(await Infrastructure.GetMessagesAsync()).Content);
    }

    [Fact]
    public async Task UniqueConstraint_DuplicateMessageIdInsertedDirectly_IsRejectedWithError2627()
    {
        var messageId = Guid.NewGuid();
        await InsertRawAsync(messageId);

        var exception = await Assert.ThrowsAsync<SqlException>(() => InsertRawAsync(messageId));

        Assert.Equal(SqlErrorCodes.UniqueConstraintViolation, exception.Number);
        Assert.Contains("UQ_Messages_MessageId", exception.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("MessageId", "NULL", 515)]
    [InlineData("Content", "NULL", 515)]
    [InlineData("Sender", "NULL", 515)]
    [InlineData("KafkaTopic", "NULL", 515)]
    [InlineData("CreatedAtUtc", "NULL", 515)]
    [InlineData("Content", "N'   '", 547)]
    [InlineData("Content", "NCHAR(9) + NCHAR(13) + NCHAR(10)", 547)]
    [InlineData("Sender", "N''", 547)]
    [InlineData("KafkaTopic", "N''", 547)]
    [InlineData("KafkaPartition", "-1", 547)]
    [InlineData("KafkaOffset", "-5", 547)]
    [InlineData("Content", "REPLICATE(CAST(N'a' AS NVARCHAR(MAX)), 4001)", 2628)]
    [InlineData("Sender", "REPLICATE(N's', 101)", 2628)]
    [InlineData("CorrelationId", "REPLICATE(N'c', 101)", 2628)]
    public async Task Constraints_InvalidColumnValue_IsRejected(string column, string sqlValue, int expectedErrorNumber)
    {
        var exception = await Assert.ThrowsAsync<SqlException>(() => InsertRawAsync(Guid.NewGuid(), new Dictionary<string, string> { [column] = sqlValue }));

        Assert.Equal(expectedErrorNumber, exception.Number);
        Assert.Equal(0, await Infrastructure.CountMessagesAsync());
    }

    [Fact]
    public async Task CreateMessagesTableScript_RunTwiceOnNewDatabase_SucceedsAndCreatesEveryObjectOnce()
    {
        var database = $"ScriptTest_{Guid.NewGuid():N}";
        await Infrastructure.ExecuteAsync($"CREATE DATABASE [{database}];", "master");
        try
        {
            await Infrastructure.ExecuteScriptAsync("CreateMessagesTable.sql", database);
            await Infrastructure.ExecuteScriptAsync("CreateMessagesTable.sql", database);

            var objects = await Infrastructure.QueryStringsAsync(
                """
                SELECT name FROM sys.objects WHERE parent_object_id = OBJECT_ID(N'dbo.Messages')
                UNION ALL
                SELECT name FROM sys.indexes WHERE object_id = OBJECT_ID(N'dbo.Messages') AND name LIKE N'IX[_]%';
                """,
                database);
            Assert.Equal(ExpectedSchemaObjects.Order(StringComparer.Ordinal), objects.Order(StringComparer.Ordinal));
        }
        finally
        {
            await Infrastructure.ExecuteAsync($"ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}];", "master");
        }
    }

    [Fact]
    public async Task CreateDatabasesScript_RunAgain_SucceedsWithoutChanges()
    {
        await Infrastructure.ExecuteScriptAsync("CreateDatabases.sql", "master");

        Assert.Equal(1, await Infrastructure.ScalarAsync<int>("SELECT COUNT(*) FROM sys.databases WHERE name = N'MessagesDb_Test';", "master"));
    }

    [Theory]
    [InlineData("नमस्ते दुनिया")]
    [InlineData("你好，世界")]
    [InlineData("مرحبا بالعالم")]
    [InlineData("emoji 👋🏽🚀 and ZWJ 👨‍👩‍👧")]
    public async Task Repository_UnicodeContent_IsStoredUnchanged(string content)
    {
        await AddAsync(NewEntity(content: content, sender: "unicode-ユーザー"));

        var row = Assert.Single(await Infrastructure.GetMessagesAsync());
        Assert.Equal(content, row.Content);
        Assert.Equal("unicode-ユーザー", row.Sender);
    }

    [Fact]
    public async Task Repository_ContentAtColumnLimit_IsStoredWithoutTruncation()
    {
        var content = new string('a', 3998) + "👋";

        await AddAsync(NewEntity(content: content));

        var row = Assert.Single(await Infrastructure.GetMessagesAsync());
        Assert.Equal(4000, row.Content.Length);
        Assert.Equal(content, row.Content);
    }

    [Fact]
    public async Task ConsumedAtUtc_NotSupplied_DefaultsToCurrentUtcTime()
    {
        await Infrastructure.ExecuteAsync(
            """
            INSERT INTO dbo.Messages (MessageId, Content, Sender, KafkaTopic, KafkaPartition, KafkaOffset, CreatedAtUtc)
            VALUES (NEWID(), N'hello', N'sender', N'messages', 0, 0, SYSUTCDATETIME());
            """);

        var row = Assert.Single(await Infrastructure.GetMessagesAsync());
        Assert.InRange(row.ConsumedAtUtc, DateTime.UtcNow.AddMinutes(-2), DateTime.UtcNow.AddMinutes(2));
    }

    [Fact]
    public async Task Repository_ConcurrentInsertsOfSameMessageId_StoreExactlyOneRow()
    {
        var messageId = Guid.NewGuid();

        var results = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => AddAsync(NewEntity(messageId))));

        Assert.Single(results, r => r == SaveResult.Inserted);
        Assert.Equal(9, results.Count(r => r == SaveResult.Duplicate));
        Assert.Equal(1, await Infrastructure.CountMessagesAsync());
    }

    [Fact]
    public async Task SaveChanges_OneOfTwoRowsViolatesConstraint_StoresNeitherRow()
    {
        await using var context = Infrastructure.CreateDbContext();
        context.Messages.Add(NewEntity());
        context.Messages.Add(NewEntity(content: "   "));

        await Assert.ThrowsAsync<DbUpdateException>(() => context.SaveChangesAsync());

        Assert.Equal(0, await Infrastructure.CountMessagesAsync());
    }

    [Theory]
    [InlineData("'); DROP TABLE dbo.Messages; --")]
    [InlineData("1' OR '1'='1")]
    [InlineData("Robert'); DELETE FROM dbo.Messages WHERE ('1'='1")]
    public async Task Repository_SqlInjectionLikeContent_IsStoredAsLiteralText(string content)
    {
        await AddAsync(NewEntity(content: content, sender: content[..Math.Min(content.Length, 100)]));

        var row = Assert.Single(await Infrastructure.GetMessagesAsync());
        Assert.Equal(content, row.Content);
        Assert.Equal(1, await Infrastructure.ScalarAsync<int>("SELECT COUNT(*) FROM sys.tables WHERE name = N'Messages';"));
    }

    [Fact]
    public async Task TestDatabase_EachTest_StartsEmptyInSeparateDatabase()
    {
        await using var connection = new SqlConnection(Infrastructure.AppConnectionString);
        await connection.OpenAsync();

        Assert.Equal(InfrastructureFixture.TestDatabase, connection.Database);
        Assert.Equal(0, await Infrastructure.CountMessagesAsync());
    }

    [Fact]
    public async Task AppLogin_LeastPrivilege_CanInsertAndReadButCannotDelete()
    {
        await AddAsync(NewEntity());
        await using var connection = new SqlConnection(Infrastructure.AppConnectionString);
        await connection.OpenAsync();

        await using var select = new SqlCommand("SELECT COUNT(*) FROM dbo.Messages;", connection);
        Assert.Equal(1, (int)(await select.ExecuteScalarAsync())!);

        await using var delete = new SqlCommand("DELETE FROM dbo.Messages;", connection);
        var exception = await Assert.ThrowsAsync<SqlException>(() => delete.ExecuteNonQueryAsync());
        Assert.Equal(229, exception.Number); // permission denied
    }

    private static MessageEntity NewEntity(Guid? messageId = null, string content = "Order 1234 has been placed", string sender = "order-service", string? correlationId = null) => new()
    {
        MessageId = messageId ?? Guid.NewGuid(),
        Content = content,
        Sender = sender,
        CorrelationId = correlationId,
        KafkaTopic = "messages",
        KafkaPartition = 1,
        KafkaOffset = 42,
        CreatedAtUtc = new DateTime(2026, 12, 16, 6, 40, 0, 123, DateTimeKind.Utc).AddTicks(4567),
        ConsumedAtUtc = new DateTime(2026, 12, 16, 6, 40, 1, DateTimeKind.Utc),
    };

    private async Task<SaveResult> AddAsync(MessageEntity entity)
    {
        await using var context = Infrastructure.CreateDbContext();
        return await new MessageRepository(context).AddAsync(entity, CancellationToken.None);
    }

    /// <summary>Inserts a row with valid defaults; individual columns can be replaced with SQL expressions.</summary>
    private Task<int> InsertRawAsync(Guid messageId, IReadOnlyDictionary<string, string>? overrides = null)
    {
        var values = new Dictionary<string, string>
        {
            ["MessageId"] = "@MessageId",
            ["Content"] = "N'hello'",
            ["Sender"] = "N'sender'",
            ["CorrelationId"] = "NULL",
            ["KafkaTopic"] = "N'messages'",
            ["KafkaPartition"] = "0",
            ["KafkaOffset"] = "0",
            ["CreatedAtUtc"] = "SYSUTCDATETIME()",
        };
        foreach (var (column, expression) in overrides ?? new Dictionary<string, string>())
        {
            values[column] = expression;
        }

        var sql = $"INSERT INTO dbo.Messages ({string.Join(", ", values.Keys)}) VALUES ({string.Join(", ", values.Values)});";
        return Infrastructure.ExecuteAsync(sql, InfrastructureFixture.TestDatabase, new SqlParameter("@MessageId", messageId));
    }
}
