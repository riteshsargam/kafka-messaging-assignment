using Confluent.Kafka;
using Messaging.Publisher.Api.Extensions;
using Messaging.Publisher.Api.Options;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.UnitTests.Options;

public sealed class PublisherOptionsValidationTests
{
    [Fact]
    public void KafkaOptions_ValidConfiguration_Binds()
    {
        using var provider = BuildProvider([]);

        var options = provider.GetRequiredService<IOptions<KafkaOptions>>().Value;

        Assert.Equal("localhost:29092", options.BootstrapServers);
        Assert.Equal("messages", options.Topic.Name);
        Assert.Equal(3, options.Topic.Partitions);
        Assert.Equal(Acks.All, options.Producer.Acks);
        Assert.True(options.Producer.EnableIdempotence);
    }

    [Theory]
    [InlineData("Kafka:BootstrapServers", "", "BootstrapServers")]
    [InlineData("Kafka:Topic:Name", "", "Name")]
    [InlineData("Kafka:Topic:Name", "invalid topic name!", "topic name")]
    [InlineData("Kafka:Topic:Partitions", "0", "Partitions")]
    [InlineData("Kafka:Producer:MessageTimeoutMs", "10", "MessageTimeoutMs")]
    public void KafkaOptions_InvalidValue_FailsValidation(string key, string value, string expectedMessagePart)
    {
        using var provider = BuildProvider(new Dictionary<string, string?> { [key] = value });

        var exception = Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<KafkaOptions>>().Value);

        Assert.Contains(expectedMessagePart, exception.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void KafkaOptions_IdempotenceWithoutAcksAll_FailsValidation()
    {
        using var provider = BuildProvider(new Dictionary<string, string?> { ["Kafka:Producer:Acks"] = "Leader" });

        var exception = Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<KafkaOptions>>().Value);

        Assert.Contains("Acks must be All", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void KafkaOptions_ProducerMaxBytesAboveTopicLimit_FailsValidation()
    {
        using var provider = BuildProvider(new Dictionary<string, string?>
        {
            ["Kafka:Producer:MessageMaxBytes"] = "2000000",
            ["Kafka:Topic:MaxMessageBytes"] = "1048588",
        });

        var exception = Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<KafkaOptions>>().Value);

        Assert.Contains("MessageMaxBytes", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void KafkaOptions_MessageTimeoutNotGreaterThanLinger_FailsValidation()
    {
        using var provider = BuildProvider(new Dictionary<string, string?>
        {
            ["Kafka:Producer:MessageTimeoutMs"] = "1000",
            ["Kafka:Producer:RequestTimeoutMs"] = "1000",
            ["Kafka:Producer:LingerMs"] = "1000",
        });

        var exception = Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<KafkaOptions>>().Value);

        var failure = Assert.Single(exception.Failures);
        Assert.Contains("greater than Kafka:Producer:LingerMs", failure, StringComparison.Ordinal);
    }

    [Fact]
    public void KafkaOptions_AdminRetryMaxDelayBelowInitialDelay_FailsValidation()
    {
        using var provider = BuildProvider(new Dictionary<string, string?>
        {
            ["Kafka:Admin:RetryInitialDelayMs"] = "5000",
            ["Kafka:Admin:RetryMaxDelayMs"] = "2000",
        });

        var exception = Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<KafkaOptions>>().Value);

        var failure = Assert.Single(exception.Failures);
        Assert.Contains("RetryMaxDelayMs", failure, StringComparison.Ordinal);
    }

    [Fact]
    public void MessageValidationOptions_MaxContentLengthAboveDatabaseColumn_FailsValidation()
    {
        using var provider = BuildProvider(new Dictionary<string, string?> { ["MessageValidation:MaxContentLength"] = "4001" });

        var exception = Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<MessageValidationOptions>>().Value);

        Assert.Contains("MaxContentLength", exception.Message, StringComparison.Ordinal);
    }

    private static ServiceProvider BuildProvider(Dictionary<string, string?> overrides)
    {
        var settings = new Dictionary<string, string?>
        {
            ["Kafka:BootstrapServers"] = "localhost:29092",
            ["Kafka:Topic:Name"] = "messages",
        };
        foreach (var (key, value) in overrides)
        {
            settings[key] = value;
        }

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IConfiguration>(configuration);
        services.AddPublisherServices(configuration);
        return services.BuildServiceProvider();
    }
}
