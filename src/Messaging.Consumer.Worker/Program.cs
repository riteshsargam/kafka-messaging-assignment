using Messaging.Consumer.Worker.Extensions;
using Messaging.Consumer.Worker.Logging;
using Serilog;

namespace Messaging.Consumer.Worker;

public static class Program
{
    public static async Task<int> Main(string[] args)
    {
        var builder = Host.CreateApplicationBuilder(args);
        builder.Services.AddSerilog((services, loggerConfiguration) =>
            loggerConfiguration.ConfigureConsumerLogging(services.GetRequiredService<IConfiguration>()));
        builder.Services.AddMessageConsumer(builder.Configuration);

        using var host = builder.Build();
        try
        {
            // Invalid configuration (for example a missing connection string) fails here, before any message is consumed.
            await host.StartAsync();
            await host.WaitForShutdownAsync();
            return 0;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            host.Services.GetRequiredService<ILoggerFactory>()
                .CreateLogger("Messaging.Consumer.Worker")
                .LogCritical(ex, "The consumer worker failed to start or stopped unexpectedly");
            return 1;
        }
    }
}
