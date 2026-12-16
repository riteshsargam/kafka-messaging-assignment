# Summary
<details open><summary>Summary</summary>

|||
|:---|:---|
| Generated on: | 16-12-2026 - 15:18:51 |
| Coverage date: | 16-12-2026 - 15:15:25 - 16-12-2026 - 15:18:36 |
| Parser: | MultiReport (5x Cobertura) |
| Assemblies: | 3 |
| Classes: | 63 |
| Files: | 49 |
| **Line coverage:** | 91.2% (1434 of 1571) |
| Covered lines: | 1434 |
| Uncovered lines: | 137 |
| Coverable lines: | 1571 |
| Total lines: | 3079 |
| **Branch coverage:** | 78.4% (265 of 338) |
| Covered branches: | 265 |
| Total branches: | 338 |
| **Method coverage:** | [Feature is only available for sponsors](https://reportgenerator.io/pro) |

</details>

## Coverage
<details><summary>Messaging.Consumer.Worker - 90.5%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**Messaging.Consumer.Worker**|**90.5%**|**80.1%**|
|Messaging.Consumer.Worker.Extensions.ConsumerServiceCollectionExtensions|100%|50%|
|Messaging.Consumer.Worker.Kafka.ConsumedMessageMapper|100%|87.5%|
|Messaging.Consumer.Worker.Kafka.DeadLetterTopicInitializer|100%|75%|
|Messaging.Consumer.Worker.Kafka.HandleResult|100%||
|Messaging.Consumer.Worker.Kafka.KafkaClientFactory|57.8%|22.2%|
|Messaging.Consumer.Worker.Kafka.KafkaConsumerFactory|96.4%||
|Messaging.Consumer.Worker.Kafka.KafkaDeadLetterPublisher|100%|87.5%|
|Messaging.Consumer.Worker.Kafka.MessageHandlingPipeline|100%|93.7%|
|Messaging.Consumer.Worker.Kafka.OffsetCommitter|90.4%|90%|
|Messaging.Consumer.Worker.Logging.LoggingSetup|0%|0%|
|Messaging.Consumer.Worker.Options.DatabaseOptions|100%||
|Messaging.Consumer.Worker.Options.DatabaseOptionsValidator|100%|100%|
|Messaging.Consumer.Worker.Options.DeadLetterOptions|100%||
|Messaging.Consumer.Worker.Options.KafkaConsumerOptions|100%||
|Messaging.Consumer.Worker.Options.ProcessingOptions|100%||
|Messaging.Consumer.Worker.Persistence.MessageEntity|90%||
|Messaging.Consumer.Worker.Persistence.MessageRepository|100%||
|Messaging.Consumer.Worker.Persistence.MessagesDbContext|100%||
|Messaging.Consumer.Worker.Persistence.SqlErrorCodes|96.4%|70%|
|Messaging.Consumer.Worker.Processing.ConsumedMessage|100%||
|Messaging.Consumer.Worker.Processing.MessageProcessor|100%|100%|
|Messaging.Consumer.Worker.Processing.MessageValidator|100%|100%|
|Messaging.Consumer.Worker.Processing.ProcessingResult|100%||
|Messaging.Consumer.Worker.Resilience.ExponentialBackoffCalculator|100%||
|Messaging.Consumer.Worker.Resilience.FailureClassifier|100%|92.3%|
|Messaging.Consumer.Worker.Workers.ConsumerMetrics|100%||
|Messaging.Consumer.Worker.Workers.MessageConsumerWorker|84.3%|77.5%|

</details>
<details><summary>Messaging.Contracts - 100%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**Messaging.Contracts**|**100%**||
|Messaging.Contracts.MessagePublishedEvent|100%||
|Messaging.Contracts.MessageSerializer|100%||

</details>
<details><summary>Messaging.Publisher.Api - 92.2%</summary>

|**Name**|**Line**|**Branch**|
|:---|---:|---:|
|**Messaging.Publisher.Api**|**92.2%**|**76.1%**|
|Messaging.Publisher.Api.Controllers.MessagesController|100%|90.9%|
|Messaging.Publisher.Api.ErrorHandling.GlobalExceptionHandler|79.2%|70%|
|Messaging.Publisher.Api.Extensions.PublisherServiceCollectionExtensions|100%||
|Messaging.Publisher.Api.Health.HealthCheckResponseWriter|100%||
|Messaging.Publisher.Api.Idempotency.DeterministicMessageId|100%||
|Messaging.Publisher.Api.Idempotency.HybridCacheIdempotencyStore|100%|100%|
|Messaging.Publisher.Api.Idempotency.IdempotencyKeyConflictException|100%||
|Messaging.Publisher.Api.Idempotency.IdempotencyRecord|100%||
|Messaging.Publisher.Api.Idempotency.RequestFingerprint|100%||
|Messaging.Publisher.Api.Kafka.KafkaClientFactory|89.1%|44.4%|
|Messaging.Publisher.Api.Kafka.KafkaHealthCheck|100%|62.5%|
|Messaging.Publisher.Api.Kafka.KafkaMessagePublisher|95%|75%|
|Messaging.Publisher.Api.Kafka.KafkaTopicManager|85.1%|57.1%|
|Messaging.Publisher.Api.Kafka.MessagePublishException|100%||
|Messaging.Publisher.Api.Kafka.MessageTooLargeException|100%||
|Messaging.Publisher.Api.Kafka.PublishResult|100%||
|Messaging.Publisher.Api.Kafka.TopicInitializationService|73.8%|62.5%|
|Messaging.Publisher.Api.Logging.LoggingSetup|67.8%|50%|
|Messaging.Publisher.Api.Middleware.CorrelationIdHttpContextExtensions|100%|50%|
|Messaging.Publisher.Api.Middleware.CorrelationIdMiddleware|100%|100%|
|Messaging.Publisher.Api.Models.PublishMessageRequest|100%||
|Messaging.Publisher.Api.Models.PublishMessageResponse|100%||
|Messaging.Publisher.Api.Options.IdempotencyOptions|100%||
|Messaging.Publisher.Api.Options.KafkaAdminOptions|100%||
|Messaging.Publisher.Api.Options.KafkaOptions|100%||
|Messaging.Publisher.Api.Options.KafkaOptionsValidator|93.1%|80%|
|Messaging.Publisher.Api.Options.KafkaProducerOptions|100%||
|Messaging.Publisher.Api.Options.KafkaTopicOptions|100%||
|Messaging.Publisher.Api.Options.MessageValidationOptions|100%||
|Messaging.Publisher.Api.Services.MessagePublishingService|100%|100%|
|Messaging.Publisher.Api.Services.PublishMessageCommand|100%||
|Messaging.Publisher.Api.Services.PublishOutcome|100%||
|Messaging.Publisher.Api.Validation.PublishMessageRequestValidator|100%|100%|
|Messaging.Publisher.Api.Validation.RequestValidationResult|100%|100%|

</details>
