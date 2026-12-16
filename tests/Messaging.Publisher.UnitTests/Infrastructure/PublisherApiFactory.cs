using Messaging.Contracts;
using Messaging.Publisher.Api.Kafka;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Moq;

namespace Messaging.Publisher.UnitTests.Infrastructure;

/// <summary>
/// Hosts the real API pipeline in memory with the "Test" environment. Kafka is replaced by a mock, so these tests
/// need no infrastructure; the Kafka integration itself is covered by Messaging.IntegrationTests.
/// </summary>
public sealed class PublisherApiFactory : WebApplicationFactory<Program>
{
    public Mock<IMessagePublisher> Publisher { get; } = new();

    /// <summary>Messages received by the mocked publisher, with the correlation ID passed along.</summary>
    public List<(MessagePublishedEvent Message, string CorrelationId)> Published { get; } = [];

    public void ResetPublisher()
    {
        lock (Published)
        {
            Published.Clear();
        }

        Publisher.Reset();
        Publisher
            .Setup(p => p.PublishAsync(It.IsAny<MessagePublishedEvent>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync((MessagePublishedEvent message, string correlationId, CancellationToken _) =>
            {
                lock (Published)
                {
                    Published.Add((message, correlationId));
                    return new PublishResult(message.MessageId, "messages", Math.Abs(message.Sender.GetHashCode(StringComparison.Ordinal)) % 3, Published.Count - 1);
                }
            });
    }

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.UseEnvironment("Test");
        builder.ConfigureAppConfiguration((_, configuration) => configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            // Unreachable on purpose: nothing in these tests may depend on a running broker.
            ["Kafka:BootstrapServers"] = "127.0.0.1:1",
            ["Kafka:Topic:CreateOnStartup"] = "false",
            ["Kafka:Admin:HealthCheckTimeoutMs"] = "1000",
            ["FileLogging:Enabled"] = "false",
            ["MessageValidation:MaxContentLength"] = "4000",
        }));
        builder.ConfigureTestServices(services =>
        {
            services.RemoveAll<IMessagePublisher>();
            services.AddSingleton(Publisher.Object);
        });

        ResetPublisher();
    }
}
