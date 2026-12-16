using Messaging.Consumer.Worker.Extensions;
using Messaging.Consumer.Worker.Workers;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace Messaging.Consumer.UnitTests.Options;

/// <summary>Invalid configuration must stop the worker at startup with a clear message (fail fast).</summary>
public sealed class ConsumerOptionsValidationTests
{
    private const string ValidConnectionString = "Server=127.0.0.1,1;Database=MessagesDb_Test;User Id=tester;Password=not-a-real-password;TrustServerCertificate=True";

    [Fact]
    public async Task StartAsync_MissingConnectionString_FailsWithClearMessage()
    {
        using var host = BuildHost(new() { ["ConnectionStrings:MessagesDb"] = "" });

        var exception = await Assert.ThrowsAsync<OptionsValidationException>(() => host.StartAsync());

        Assert.Contains("ConnectionStrings:MessagesDb is required", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task StartAsync_MalformedConnectionString_FailsWithoutEchoingTheValue()
    {
        using var host = BuildHost(new() { ["ConnectionStrings:MessagesDb"] = "secret-password-in-a-broken-value" });

        var exception = await Assert.ThrowsAsync<OptionsValidationException>(() => host.StartAsync());

        Assert.Contains("is not a valid SQL Server connection string", exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("secret-password", exception.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("Kafka:BootstrapServers", "", "BootstrapServers")]
    [InlineData("Kafka:GroupId", "", "GroupId")]
    [InlineData("Kafka:Topic", "", "Topic")]
    [InlineData("Kafka:Topic", "bad topic!", "Topic names")]
    [InlineData("Kafka:DeadLetter:Topic", "messages", "must be different")]
    [InlineData("Kafka:SessionTimeoutMs", "60000", "MaxPollIntervalMs")]
    [InlineData("Processing:RetryMaxDelayMs", "120000", "RetryMaxDelayMs")]
    public async Task StartAsync_InvalidKafkaOrProcessingSetting_FailsAtStartup(string key, string value, string expectedMessagePart)
    {
        var overrides = new Dictionary<string, string?> { [key] = value };
        if (key == "Kafka:SessionTimeoutMs")
        {
            overrides["Kafka:MaxPollIntervalMs"] = "30000";
        }

        if (key == "Processing:RetryMaxDelayMs")
        {
            overrides["Kafka:MaxPollIntervalMs"] = "60000";
        }

        using var host = BuildHost(overrides);

        var exception = await Assert.ThrowsAsync<OptionsValidationException>(() => host.StartAsync());

        Assert.Contains(expectedMessagePart, exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AddMessageConsumer_ValidConfiguration_RegistersACompleteServiceGraph()
    {
        using var host = BuildHost([], validateServiceGraph: true);

        var hostedServices = host.Services.GetServices<IHostedService>();

        Assert.Contains(hostedServices, service => service is MessageConsumerWorker);
    }

    private static IHost BuildHost(Dictionary<string, string?> overrides, bool validateServiceGraph = false)
    {
        var settings = new Dictionary<string, string?>
        {
            ["Kafka:BootstrapServers"] = "127.0.0.1:1",
            ["ConnectionStrings:MessagesDb"] = ValidConnectionString,
        };
        foreach (var (key, value) in overrides)
        {
            settings[key] = value;
        }

        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true, EnvironmentName = "Test" });
        builder.Configuration.AddInMemoryCollection(settings);
        builder.Services.AddLogging();
        builder.Services.AddMessageConsumer(builder.Configuration);
        if (validateServiceGraph)
        {
            builder.ConfigureContainer(new DefaultServiceProviderFactory(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true }));
        }

        return builder.Build();
    }
}
