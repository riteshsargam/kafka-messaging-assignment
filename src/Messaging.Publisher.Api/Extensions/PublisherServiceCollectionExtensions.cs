using Messaging.Publisher.Api.Idempotency;
using Messaging.Publisher.Api.Kafka;
using Messaging.Publisher.Api.Options;
using Messaging.Publisher.Api.Services;
using Messaging.Publisher.Api.Validation;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.Api.Extensions;

public static class PublisherServiceCollectionExtensions
{
    /// <summary>Registers options (validated at startup), validation, publishing and Kafka infrastructure.</summary>
    public static IServiceCollection AddPublisherServices(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);

        services.AddOptions<KafkaOptions>()
            .Bind(configuration.GetSection(KafkaOptions.SectionName))
            .ValidateDataAnnotations()
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<KafkaOptions>, KafkaOptionsValidator>();

        services.AddOptions<MessageValidationOptions>()
            .Bind(configuration.GetSection(MessageValidationOptions.SectionName))
            .ValidateDataAnnotations()
            .ValidateOnStart();

        services.AddOptions<IdempotencyOptions>()
            .Bind(configuration.GetSection(IdempotencyOptions.SectionName))
            .ValidateDataAnnotations()
            .ValidateOnStart();

        // Kestrel rejects request bodies above the configured size with 413 before they are read.
        services.AddOptions<KestrelServerOptions>()
            .Configure<IOptions<MessageValidationOptions>>((kestrel, validation) =>
                kestrel.Limits.MaxRequestBodySize = validation.Value.MaxRequestBodyBytes);

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton<IPublishMessageRequestValidator, PublishMessageRequestValidator>();
        services.AddSingleton<IMessagePublishingService, MessagePublishingService>();

        services.AddHybridCache();
        services.AddSingleton<IIdempotencyStore, HybridCacheIdempotencyStore>();

        // Kafka clients are thread-safe and expensive to create: one instance per application.
        services.AddSingleton(provider => KafkaClientFactory.CreateProducer(
            provider.GetRequiredService<IOptions<KafkaOptions>>().Value,
            provider.GetRequiredService<ILoggerFactory>().CreateLogger("Messaging.Publisher.Api.Kafka.Producer")));
        services.AddSingleton(provider => KafkaClientFactory.CreateAdminClient(
            provider.GetRequiredService<IOptions<KafkaOptions>>().Value,
            provider.GetRequiredService<ILoggerFactory>().CreateLogger("Messaging.Publisher.Api.Kafka.Admin")));
        services.AddSingleton<IMessagePublisher, KafkaMessagePublisher>();
        services.AddSingleton<KafkaTopicManager>();
        services.AddHostedService<TopicInitializationService>();

        services.AddHealthChecks().AddCheck<KafkaHealthCheck>("kafka");

        return services;
    }
}
