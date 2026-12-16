namespace Messaging.IntegrationTests.Infrastructure;

/// <summary>All integration tests share one Kafka broker and one SQL Server and run one at a time.</summary>
[CollectionDefinition(Name)]
public sealed class IntegrationTestCollection : ICollectionFixture<InfrastructureFixture>
{
    public const string Name = "Kafka and SQL Server";
}

/// <summary>Each test starts with an empty test database and uses its own topic and consumer group.</summary>
public abstract class IntegrationTestBase(InfrastructureFixture infrastructure) : IAsyncLifetime
{
    protected InfrastructureFixture Infrastructure { get; } = infrastructure;

    public virtual Task InitializeAsync() => Infrastructure.ResetDatabaseAsync();

    public virtual Task DisposeAsync() => Task.CompletedTask;

    protected static string UniqueName(string prefix) => $"it-{prefix}-{Guid.NewGuid():N}";
}
