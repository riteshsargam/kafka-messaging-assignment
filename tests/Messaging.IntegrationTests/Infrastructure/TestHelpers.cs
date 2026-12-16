namespace Messaging.IntegrationTests.Infrastructure;

/// <summary>Locates repository files (SQL scripts, the worker's appsettings) from the test output folder.</summary>
internal static class RepositoryPaths
{
    public static string Root { get; } = FindRoot();

    public static string WorkerProject => Path.Combine(Root, "src", "Messaging.Consumer.Worker");

    public static string DatabaseScript(string fileName) => Path.Combine(Root, "database", fileName);

    private static string FindRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "KafkaMessaging.slnx")))
        {
            directory = directory.Parent;
        }

        return directory?.FullName ?? throw new InvalidOperationException("Could not find the repository root (KafkaMessaging.slnx).");
    }
}

/// <summary>Polls a condition instead of sleeping for a fixed time.</summary>
internal static class Eventually
{
    public static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(30);

    public static async Task<T> UntilAsync<T>(Func<Task<T>> probe, Func<T, bool> condition, string because, TimeSpan? timeout = null)
    {
        var limit = timeout ?? DefaultTimeout;
        var deadline = DateTime.UtcNow + limit;
        while (true)
        {
            var value = await probe();
            if (condition(value))
            {
                return value;
            }

            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException($"Timed out after {limit.TotalSeconds:0} s waiting until {because}. Last value: {value}");
            }

            await Task.Delay(250);
        }
    }

    public static Task UntilAsync(Func<Task<bool>> condition, string because, TimeSpan? timeout = null) =>
        UntilAsync(condition, value => value, because, timeout);

    public static Task UntilAsync(Func<bool> condition, string because, TimeSpan? timeout = null) =>
        UntilAsync(() => Task.FromResult(condition()), value => value, because, timeout);
}

/// <summary>A row of dbo.Messages read back by the tests.</summary>
public sealed record StoredMessage(
    long Id,
    Guid MessageId,
    string Content,
    string Sender,
    string? CorrelationId,
    string KafkaTopic,
    int KafkaPartition,
    long KafkaOffset,
    DateTime CreatedAtUtc,
    DateTime ConsumedAtUtc);
