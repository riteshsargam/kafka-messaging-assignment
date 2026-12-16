using System.Globalization;
using Serilog;
using Serilog.Core;
using Serilog.Events;

namespace Messaging.Consumer.Worker.Logging;

/// <summary>Structured logging to the console and, when enabled, to a rolling file (the evidence logs).</summary>
public static class LoggingSetup
{
    // :l renders scalars such as GUIDs and enums as plain text; properties are appended as JSON.
    public const string OutputTemplate =
        "[{Timestamp:yyyy-MM-dd HH:mm:ss.fff zzz} {Level:u3}] {SourceContext}: {Message:l} {Properties:j}{NewLine}{Exception}";

    public static LoggerConfiguration ConfigureConsumerLogging(this LoggerConfiguration loggerConfiguration, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(loggerConfiguration);
        ArgumentNullException.ThrowIfNull(configuration);

        loggerConfiguration
            .ReadFrom.Configuration(configuration)
            .Enrich.FromLogContext()
            .Enrich.With(new RemovePropertiesEnricher("EventId", "ParentId", "SpanId", "TraceId"))
            .WriteTo.Console(outputTemplate: OutputTemplate, formatProvider: CultureInfo.InvariantCulture);

        var fileLogging = configuration.GetSection("FileLogging");
        if (fileLogging.GetValue<bool>("Enabled"))
        {
            loggerConfiguration.WriteTo.File(
                fileLogging["Path"] ?? "logs/consumer-.log",
                outputTemplate: OutputTemplate,
                formatProvider: CultureInfo.InvariantCulture,
                rollingInterval: RollingInterval.Day,
                retainedFileCountLimit: 14,
                shared: true);
        }

        return loggerConfiguration;
    }

    private sealed class RemovePropertiesEnricher(params string[] propertyNames) : ILogEventEnricher
    {
        public void Enrich(LogEvent logEvent, ILogEventPropertyFactory propertyFactory)
        {
            foreach (var propertyName in propertyNames)
            {
                logEvent.RemovePropertyIfPresent(propertyName);
            }
        }
    }
}
