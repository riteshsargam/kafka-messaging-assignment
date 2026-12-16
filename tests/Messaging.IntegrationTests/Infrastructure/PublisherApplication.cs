using System.Net.Http.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;

namespace Messaging.IntegrationTests.Infrastructure;

/// <summary>The real publisher API (in-memory test server) connected to the Testcontainers Kafka broker.</summary>
public sealed class PublisherApplication(string bootstrapServers, string topic, IReadOnlyDictionary<string, string?>? overrides = null)
    : WebApplicationFactory<Program>
{
    public const string Endpoint = "/api/messages";

    public async Task<HttpResponseMessage> PostAsync(string content, string sender, string? correlationId = null, string? idempotencyKey = null)
    {
        using var client = CreateClient();
        using var request = new HttpRequestMessage(HttpMethod.Post, Endpoint) { Content = JsonContent.Create(new { content, sender }) };
        if (correlationId is not null)
        {
            request.Headers.Add("X-Correlation-ID", correlationId);
        }

        if (idempotencyKey is not null)
        {
            request.Headers.Add("Idempotency-Key", idempotencyKey);
        }

        return await client.SendAsync(request);
    }

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var settings = new Dictionary<string, string?>
        {
            ["Kafka:BootstrapServers"] = bootstrapServers,
            ["Kafka:Topic:Name"] = topic,
            ["Kafka:Topic:Partitions"] = "3",
            ["Kafka:Topic:RetentionMs"] = "3600000",
            ["Kafka:Producer:MessageTimeoutMs"] = "5000",
            ["Kafka:Producer:RequestTimeoutMs"] = "3000",
            ["Kafka:Admin:RequestTimeoutMs"] = "5000",
            ["Kafka:Admin:RetryInitialDelayMs"] = "200",
            ["Kafka:Admin:RetryMaxDelayMs"] = "2000",
            ["Kafka:Admin:HealthCheckTimeoutMs"] = "2000",
            ["FileLogging:Enabled"] = "false",
            ["Serilog:MinimumLevel:Default"] = "Warning",
        };
        foreach (var (key, value) in overrides ?? new Dictionary<string, string?>())
        {
            settings[key] = value;
        }

        builder.UseEnvironment("Test");
        builder.ConfigureAppConfiguration((_, configuration) => configuration.AddInMemoryCollection(settings));
    }
}
