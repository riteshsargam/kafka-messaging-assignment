using Messaging.Consumer.Worker.Kafka;
using Messaging.Consumer.Worker.Options;
using Messaging.Consumer.Worker.Persistence;
using Messaging.Consumer.Worker.Processing;
using Messaging.Consumer.Worker.Resilience;
using Messaging.Consumer.Worker.Workers;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Messaging.Consumer.Worker.Extensions;

public static class ConsumerServiceCollectionExtensions
{
    /// <summary>Registers options (validated at startup), Kafka infrastructure, persistence and the consumer worker.</summary>
    public static IServiceCollection AddMessageConsumer(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);

        services.AddOptions<KafkaConsumerOptions>()
            .Bind(configuration.GetSection(KafkaConsumerOptions.SectionName))
            .ValidateDataAnnotations()
            .Validate(o => o.MaxPollIntervalMs >= o.SessionTimeoutMs, "Kafka:MaxPollIntervalMs must be greater than or equal to Kafka:SessionTimeoutMs.")
            .Validate(
                o => o.DeadLetter is null || !string.Equals(o.Topic, o.DeadLetter.Topic, StringComparison.Ordinal),
                "Kafka:DeadLetter:Topic must be different from Kafka:Topic.")
            .ValidateOnStart();

        services.AddOptions<ProcessingOptions>()
            .Bind(configuration.GetSection(ProcessingOptions.SectionName))
            .ValidateDataAnnotations()
            .Validate(o => o.RetryMaxDelayMs >= o.RetryInitialDelayMs, "Processing:RetryMaxDelayMs must be greater than or equal to Processing:RetryInitialDelayMs.")
            .Validate<IOptions<KafkaConsumerOptions>>(
                (processing, kafka) => processing.RetryMaxDelayMs < kafka.Value.MaxPollIntervalMs,
                "Processing:RetryMaxDelayMs must be lower than Kafka:MaxPollIntervalMs so the consumer keeps polling (and stays in its group) while it retries.")
            .ValidateOnStart();

        services.AddOptions<DatabaseOptions>()
            .Bind(configuration.GetSection(DatabaseOptions.SectionName))
            .Configure(o => o.ConnectionString = configuration.GetConnectionString(DatabaseOptions.ConnectionStringName) ?? string.Empty)
            .ValidateDataAnnotations()
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<DatabaseOptions>, DatabaseOptionsValidator>();

        services.AddDbContext<MessagesDbContext>((provider, options) =>
        {
            var database = provider.GetRequiredService<IOptions<DatabaseOptions>>().Value;

            // The consume loop retries with its own backoff. SqlClient's pool blocking period would otherwise make
            // connection attempts fail fast for up to a minute after the database is back.
            var connectionString = new SqlConnectionStringBuilder(database.ConnectionString) { PoolBlockingPeriod = PoolBlockingPeriod.NeverBlock };

            // No EnableRetryOnFailure: the consume loop retries instead, rewinding the partition and continuing to
            // poll, so a long outage neither blocks the consumer group nor commits a failed message.
            options.UseSqlServer(connectionString.ConnectionString, sql => sql.CommandTimeout(database.CommandTimeoutSeconds));

            // Failures are logged once, with the Kafka context, by the message handling pipeline.
            options.ConfigureWarnings(warnings => warnings.Log(
                (CoreEventId.SaveChangesFailed, LogLevel.Debug),
                (RelationalEventId.CommandError, LogLevel.Debug),
                (RelationalEventId.ConnectionError, LogLevel.Debug)));
        });

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton<ConsumerMetrics>();
        services.AddSingleton<IMessageValidator, MessageValidator>();
        services.AddScoped<IMessageRepository, MessageRepository>();
        services.AddScoped<IMessageProcessor, MessageProcessor>();
        services.AddSingleton<IFailureClassifier, FailureClassifier>();
        services.AddSingleton<IRetryDelayCalculator, ExponentialBackoffCalculator>();
        services.AddSingleton<IOffsetCommitter, OffsetCommitter>();
        services.AddSingleton(provider => KafkaClientFactory.CreateDeadLetterProducer(
            provider.GetRequiredService<IOptions<KafkaConsumerOptions>>().Value,
            provider.GetRequiredService<ILoggerFactory>().CreateLogger("Messaging.Consumer.Worker.Kafka.DeadLetterProducer")));
        services.AddSingleton<IDeadLetterPublisher, KafkaDeadLetterPublisher>();
        services.AddSingleton<IDeadLetterTopicInitializer, DeadLetterTopicInitializer>();
        services.AddSingleton<IKafkaConsumerFactory, KafkaConsumerFactory>();
        services.AddSingleton<IMessageHandlingPipeline, MessageHandlingPipeline>();
        services.AddHostedService<MessageConsumerWorker>();

        // Leaves time to finish the in-flight message, commit it and leave the consumer group.
        services.Configure<HostOptions>(options => options.ShutdownTimeout = TimeSpan.FromSeconds(45));

        return services;
    }
}
