using Confluent.Kafka;
using Messaging.Publisher.Api.Options;

namespace Messaging.Publisher.Api.Kafka;

/// <summary>Builds Kafka clients from configuration and routes librdkafka logs and errors into <see cref="ILogger"/>.</summary>
internal static class KafkaClientFactory
{
    public static IProducer<string, string> CreateProducer(KafkaOptions options, ILogger logger)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers,
            ClientId = options.ClientId,
            Acks = options.Producer.Acks,
            EnableIdempotence = options.Producer.EnableIdempotence,
            MessageTimeoutMs = options.Producer.MessageTimeoutMs,
            RequestTimeoutMs = options.Producer.RequestTimeoutMs,
            LingerMs = options.Producer.LingerMs,
            MessageMaxBytes = options.Producer.MessageMaxBytes,
        };

        return new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, error) => LogClientError(logger, error))
            .SetLogHandler((_, message) => LogClientMessage(logger, message))
            .Build();
    }

    public static IAdminClient CreateAdminClient(KafkaOptions options, ILogger logger)
    {
        var config = new AdminClientConfig
        {
            BootstrapServers = options.BootstrapServers,
            ClientId = $"{options.ClientId}-admin",
        };

        return new AdminClientBuilder(config)
            .SetErrorHandler((_, error) => LogClientError(logger, error))
            .SetLogHandler((_, message) => LogClientMessage(logger, message))
            .Build();
    }

    internal static LogLevel ToLogLevel(SyslogLevel level) => level switch
    {
        SyslogLevel.Emergency or SyslogLevel.Alert or SyslogLevel.Critical => LogLevel.Error,
        // librdkafka reports connection problems at error level although it reconnects on its own.
        SyslogLevel.Error or SyslogLevel.Warning => LogLevel.Warning,
        SyslogLevel.Notice => LogLevel.Information,
        _ => LogLevel.Debug,
    };

    private static void LogClientError(ILogger logger, Error error)
    {
        if (error.IsFatal)
        {
            logger.LogCritical("Fatal Kafka client error: {KafkaError} ({KafkaErrorCode})", error.Reason, error.Code);
        }
        else
        {
            logger.LogWarning("Kafka client error: {KafkaError} ({KafkaErrorCode}); the client keeps reconnecting", error.Reason, error.Code);
        }
    }

    private static void LogClientMessage(ILogger logger, LogMessage message) =>
        logger.Log(ToLogLevel(message.Level), "librdkafka {KafkaLogFacility}: {KafkaLogMessage}", message.Facility, message.Message);
}
