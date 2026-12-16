using Messaging.Consumer.Worker.Extensions;
using Messaging.Consumer.Worker.Workers;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Testing;

namespace Messaging.IntegrationTests.Infrastructure;

/// <summary>
/// Runs the real consumer worker in-process: same service registration as Program.Main, the worker's own
/// appsettings.json plus appsettings.Test.json, and test-specific topic, group and database settings.
/// </summary>
public sealed class ConsumerHost : IAsyncDisposable
{
    private readonly IHost _host;
    private bool _started;
    private bool _stopped;

    private ConsumerHost(IHost host)
    {
        _host = host;
    }

    public FakeLogCollector Logs => _host.Services.GetFakeLogCollector();

    public ConsumerMetrics Metrics => _host.Services.GetRequiredService<ConsumerMetrics>();

    public static ConsumerHost Create(
        InfrastructureFixture infrastructure,
        string topic,
        string groupId,
        IReadOnlyDictionary<string, string?>? overrides = null)
    {
        var settings = new Dictionary<string, string?>
        {
            ["Kafka:BootstrapServers"] = infrastructure.BootstrapServers,
            ["Kafka:Topic"] = topic,
            ["Kafka:GroupId"] = groupId,
            ["Kafka:DeadLetter:Topic"] = $"{topic}.dlt",
            ["ConnectionStrings:MessagesDb"] = infrastructure.AppConnectionString,
        };
        foreach (var (key, value) in overrides ?? new Dictionary<string, string?>())
        {
            settings[key] = value;
        }

        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
        {
            EnvironmentName = "Test",
            ContentRootPath = RepositoryPaths.WorkerProject,
            ApplicationName = "Messaging.Consumer.Worker",
        });
        builder.Configuration.AddInMemoryCollection(settings);
        builder.Logging.ClearProviders();
        builder.Logging.AddFakeLogging();
        builder.Logging.SetMinimumLevel(LogLevel.Information);
        builder.Services.AddMessageConsumer(builder.Configuration);

        return new ConsumerHost(builder.Build());
    }

    public static async Task<ConsumerHost> StartAsync(
        InfrastructureFixture infrastructure,
        string topic,
        string groupId,
        IReadOnlyDictionary<string, string?>? overrides = null)
    {
        var host = Create(infrastructure, topic, groupId, overrides);
        await host.StartAsync();
        return host;
    }

    public async Task StartAsync()
    {
        await _host.StartAsync();
        _started = true;
    }

    /// <summary>Graceful shutdown: finishes the in-flight message, commits and leaves the consumer group.</summary>
    public async Task StopAsync()
    {
        if (_started && !_stopped)
        {
            _stopped = true;
            await _host.StopAsync();
        }
    }

    /// <summary>Simulated crash: the host stops without waiting for the worker to finish.</summary>
    public async Task KillAsync()
    {
        _stopped = true;
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await _host.StopAsync(cancelled.Token);
        _host.Dispose();
    }

    /// <summary>True once the consumer logged its first partition assignment.</summary>
    public bool HasAssignment() =>
        Logs.GetSnapshot().Any(r => r.Message.StartsWith("Partitions assigned", StringComparison.Ordinal) && !r.Message.Contains("(none)", StringComparison.Ordinal));

    public async ValueTask DisposeAsync()
    {
        try
        {
            await StopAsync();
        }
        finally
        {
            _host.Dispose();
        }
    }
}
