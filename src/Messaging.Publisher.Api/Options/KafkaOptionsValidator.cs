using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Messaging.Publisher.Api.Options;

/// <summary>Cross-field rules for <see cref="KafkaOptions"/> that data annotations cannot express.</summary>
public sealed class KafkaOptionsValidator : IValidateOptions<KafkaOptions>
{
    public ValidateOptionsResult Validate(string? name, KafkaOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (options.Producer is null || options.Topic is null || options.Admin is null)
        {
            // Missing sections are reported by the data-annotation validator.
            return ValidateOptionsResult.Skip;
        }

        var failures = new List<string>();
        var producer = options.Producer;

        if (producer.EnableIdempotence && producer.Acks != Acks.All)
        {
            failures.Add("Kafka:Producer:Acks must be All when Kafka:Producer:EnableIdempotence is true.");
        }

        if (producer.MessageTimeoutMs <= producer.LingerMs)
        {
            failures.Add("Kafka:Producer:MessageTimeoutMs must be greater than Kafka:Producer:LingerMs.");
        }

        if (producer.MessageTimeoutMs < producer.RequestTimeoutMs)
        {
            failures.Add("Kafka:Producer:MessageTimeoutMs must be greater than or equal to Kafka:Producer:RequestTimeoutMs.");
        }

        if (producer.MessageMaxBytes > options.Topic.MaxMessageBytes)
        {
            failures.Add("Kafka:Producer:MessageMaxBytes must not exceed Kafka:Topic:MaxMessageBytes.");
        }

        if (options.Admin.RetryMaxDelayMs < options.Admin.RetryInitialDelayMs)
        {
            failures.Add("Kafka:Admin:RetryMaxDelayMs must be greater than or equal to Kafka:Admin:RetryInitialDelayMs.");
        }

        return failures.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(failures);
    }
}
