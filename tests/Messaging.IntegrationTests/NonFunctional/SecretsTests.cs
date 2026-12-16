using System.Text.RegularExpressions;
using Messaging.Contracts;
using Messaging.IntegrationTests.Infrastructure;

namespace Messaging.IntegrationTests.NonFunctional;

/// <summary>No credentials in source control (file scan; no Docker needed).</summary>
[Trait("Category", "Security")]
public sealed partial class RepositorySecretsTests
{
    private static readonly string[] ScannedExtensions = [".cs", ".json", ".yml", ".yaml", ".sql", ".ps1", ".http", ".md", ".props", ".csproj", ".slnx", ".example", ".txt", ".log"];
    private static readonly string[] ExcludedDirectories = ["bin", "obj", ".git", ".vs", "TestResults", "coverage"];

    [Fact]
    public void ApplicationFiles_ContainNoHardCodedPasswords()
    {
        var offenders = new List<string>();
        foreach (var file in RepositoryFiles().Where(f => !IsTestCode(f)))
        {
            foreach (Match match in PasswordAssignment().Matches(ReadShared(file)))
            {
                var value = match.Groups["value"].Value;
                if (!IsPlaceholder(value))
                {
                    offenders.Add($"{Path.GetRelativePath(RepositoryPaths.Root, file)}: {match.Value}");
                }
            }
        }

        Assert.Empty(offenders);
    }

    [Fact]
    public void LocalSecretsFromDotEnv_NeverAppearInRepositoryFilesOrLogs()
    {
        var envFile = Path.Combine(RepositoryPaths.Root, ".env");
        if (!File.Exists(envFile))
        {
            // Nothing to compare against (for example on a build server without a local environment).
            return;
        }

        var secrets = File.ReadAllLines(envFile)
            .Select(line => line.Split('=', 2))
            .Where(parts => parts.Length == 2 && parts[0].Contains("PASSWORD", StringComparison.OrdinalIgnoreCase) && parts[1].Trim().Length >= 8)
            .Select(parts => parts[1].Trim())
            .ToList();
        var logFiles = Directory.Exists(Path.Combine(RepositoryPaths.Root, "logs"))
            ? Directory.EnumerateFiles(Path.Combine(RepositoryPaths.Root, "logs"), "*", SearchOption.AllDirectories)
            : [];

        var leaks = RepositoryFiles()
            .Concat(logFiles)
            .Where(file =>
            {
                var text = ReadShared(file);
                return secrets.Any(secret => text.Contains(secret, StringComparison.Ordinal));
            })
            .Select(file => Path.GetRelativePath(RepositoryPaths.Root, file))
            .ToList();

        Assert.Empty(leaks);
    }

    private static string ReadShared(string file)
    {
        // Running applications keep their log files open for writing.
        using var stream = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }

    private static IEnumerable<string> RepositoryFiles()
    {
        // The root logs/ folder holds local, git-ignored run logs; it is scanned separately for leaked secrets.
        var localLogs = Path.Combine(RepositoryPaths.Root, "logs");
        var pending = new Stack<string>([RepositoryPaths.Root]);
        while (pending.Count > 0)
        {
            var directory = pending.Pop();
            foreach (var child in Directory.EnumerateDirectories(directory))
            {
                if (!ExcludedDirectories.Contains(Path.GetFileName(child), StringComparer.OrdinalIgnoreCase)
                    && !string.Equals(child, localLogs, StringComparison.OrdinalIgnoreCase))
                {
                    pending.Push(child);
                }
            }

            foreach (var file in Directory.EnumerateFiles(directory))
            {
                var name = Path.GetFileName(file);
                if (name != ".env" && (ScannedExtensions.Contains(Path.GetExtension(file), StringComparer.OrdinalIgnoreCase) || name.StartsWith(".env.", StringComparison.Ordinal)))
                {
                    yield return file;
                }
            }
        }
    }

    private static bool IsTestCode(string file) =>
        Path.GetRelativePath(RepositoryPaths.Root, file).StartsWith("tests", StringComparison.OrdinalIgnoreCase);

    /// <summary>Allowed values: placeholders (&lt;...&gt;), variables ($x, $(x), ${x}) and code identifiers.</summary>
    private static bool IsPlaceholder(string value) =>
        value.Length == 0
        || value[0] is '<' or '$' or '{' or '('
        || value.Contains("Password", StringComparison.OrdinalIgnoreCase);

    [GeneratedRegex(@"(?i)(?:password|pwd)\s*[=:]\s*N?[""']?(?<value>[^;""'\s,)]*)")]
    private static partial Regex PasswordAssignment();
}

/// <summary>Logged information never includes the database password, even when the login fails.</summary>
[Collection(IntegrationTestCollection.Name)]
[Trait("Category", "Integration")]
public sealed class LogSecretsTests(InfrastructureFixture infrastructure) : IntegrationTestBase(infrastructure)
{
    [Fact]
    public async Task ConsumerLogs_SuccessAndLoginFailure_NeverContainThePassword()
    {
        var topic = UniqueName("nft-secrets");
        await Infrastructure.CreateTopicAsync(topic);
        var wrongPassword = $"Wrong-{Guid.NewGuid():N}";
        var wrongConnectionString = Infrastructure.AppConnectionString.Replace(Infrastructure.AppLoginPassword, wrongPassword, StringComparison.Ordinal);
        await Infrastructure.ProduceEventAsync(topic, new MessagePublishedEvent
        {
            MessageId = Guid.NewGuid(),
            Content = "secret scanning",
            Sender = "nft",
            CreatedAtUtc = DateTimeOffset.UtcNow,
        });

        await using (var failing = await ConsumerHost.StartAsync(Infrastructure, topic, UniqueName("group"), new Dictionary<string, string?> { ["ConnectionStrings:MessagesDb"] = wrongConnectionString }))
        {
            await Eventually.UntilAsync(() => failing.Metrics.TransientFailures >= 2, "the consumer failed to log in and retried");
            AssertLogsDoNotContain(failing, wrongPassword);
        }

        await using var working = await ConsumerHost.StartAsync(Infrastructure, topic, UniqueName("group"));
        await Eventually.UntilAsync(async () => await Infrastructure.CountMessagesAsync() == 1, "the message is stored");
        AssertLogsDoNotContain(working, Infrastructure.AppLoginPassword);
    }

    private static void AssertLogsDoNotContain(ConsumerHost host, string secret)
    {
        var records = host.Logs.GetSnapshot();
        Assert.NotEmpty(records);
        foreach (var record in records)
        {
            var text = string.Join(
                '\n',
                record.Message,
                record.Exception?.ToString(),
                string.Join(';', record.StructuredState?.Select(s => s.Value) ?? []),
                string.Join(';', record.Scopes.Select(s => s?.ToString())));
            Assert.DoesNotContain(secret, text, StringComparison.Ordinal);
        }
    }
}
