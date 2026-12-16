using Messaging.Publisher.Api.Options;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.Api.Kafka;

/// <summary>
/// Creates the Kafka topic in the background, retrying with exponential backoff, so the API starts
/// and stays responsive even when Kafka is down.
/// </summary>
public sealed class TopicInitializationService(
    KafkaTopicManager topicManager,
    IOptions<KafkaOptions> options,
    ILogger<TopicInitializationService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var kafka = options.Value;
        if (!kafka.Topic.CreateOnStartup)
        {
            logger.LogInformation("Topic creation on startup is disabled (Kafka:Topic:CreateOnStartup is false)");
            return;
        }

        // Let host startup continue; the admin client calls below can block while Kafka is unreachable.
        await Task.Yield();

        var delay = TimeSpan.FromMilliseconds(kafka.Admin.RetryInitialDelayMs);
        var maxDelay = TimeSpan.FromMilliseconds(kafka.Admin.RetryMaxDelayMs);

        for (var attempt = 1; !stoppingToken.IsCancellationRequested; attempt++)
        {
            try
            {
                await topicManager.EnsureTopicExistsAsync();
                return;
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                if (attempt == 1)
                {
                    logger.LogError(ex, "Could not create or verify Kafka topic {KafkaTopic}; retrying in {RetryDelayMs} ms", kafka.Topic.Name, (long)delay.TotalMilliseconds);
                }
                else
                {
                    logger.LogWarning(
                        "Could not create or verify Kafka topic {KafkaTopic} (attempt {Attempt}): {Error}; retrying in {RetryDelayMs} ms",
                        kafka.Topic.Name,
                        attempt,
                        ex.Message,
                        (long)delay.TotalMilliseconds);
                }
            }

            try
            {
                await Task.Delay(delay, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, maxDelay.Ticks));
        }
    }
}
