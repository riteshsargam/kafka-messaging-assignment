using Confluent.Kafka;
using Messaging.Consumer.Worker.Options;

namespace Messaging.Consumer.Worker.Kafka;

/// <summary>Builds the dead-letter producer and routes librdkafka logs into <see cref="ILogger"/>.</summary>
internal static class KafkaClientFactory
{
    public static IProducer<string?, byte[]?> CreateDeadLetterProducer(KafkaConsumerOptions options, ILogger logger)
    {
        var deadLetter = options.DeadLetter;
        var config = new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers,
            ClientId = $"{options.ClientId}-dead-letter",
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = deadLetter.MessageTimeoutMs,
            RequestTimeoutMs = Math.Min(5_000, deadLetter.MessageTimeoutMs),
        };

        return new ProducerBuilder<string?, byte[]?>(config)
            .SetErrorHandler((_, error) => LogClientError(logger, error))
            .SetLogHandler((_, message) => LogClientMessage(logger, message))
            .Build();
    }

    public static IAdminClient CreateAdminClient(KafkaConsumerOptions options, ILogger logger) =>
        new AdminClientBuilder(new AdminClientConfig { BootstrapServers = options.BootstrapServers, ClientId = $"{options.ClientId}-admin" })
            .SetErrorHandler((_, error) => LogClientError(logger, error))
            .SetLogHandler((_, message) => LogClientMessage(logger, message))
            .Build();

    internal static LogLevel ToLogLevel(SyslogLevel level) => level switch
    {
        SyslogLevel.Emergency or SyslogLevel.Alert or SyslogLevel.Critical => LogLevel.Error,
        // librdkafka reports connection problems at error level although it reconnects on its own.
        SyslogLevel.Error or SyslogLevel.Warning => LogLevel.Warning,
        SyslogLevel.Notice => LogLevel.Information,
        _ => LogLevel.Debug,
    };

    internal static void LogClientMessage(ILogger logger, LogMessage message) =>
        logger.Log(ToLogLevel(message.Level), "librdkafka {KafkaLogFacility}: {KafkaLogMessage}", message.Facility, message.Message);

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
}
