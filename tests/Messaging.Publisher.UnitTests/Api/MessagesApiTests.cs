using System.Net;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Messaging.Contracts;
using Messaging.Publisher.Api.Kafka;
using Messaging.Publisher.UnitTests.Infrastructure;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Moq;

namespace Messaging.Publisher.UnitTests.Api;

/// <summary>In-memory API tests (real middleware, validation and error handling; Kafka mocked).</summary>
public sealed class MessagesApiTests(PublisherApiFactory factory) : IClassFixture<PublisherApiFactory>
{
    private const string Endpoint = "/api/messages";

    [Fact]
    public async Task PostMessage_ValidRequest_Returns202WithPublishResult()
    {
        using var client = CreateClient();

        using var response = await client.PostAsync(Endpoint, Json("""{"content":"Order 1234 has been placed","sender":"order-service"}"""));

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var body = await ReadJsonAsync(response);
        var (message, _) = Assert.Single(factory.Published);
        Assert.Equal(message.MessageId, body.GetProperty("messageId").GetGuid());
        Assert.Equal("messages", body.GetProperty("topic").GetString());
        Assert.InRange(body.GetProperty("partition").GetInt32(), 0, 2);
        Assert.Equal(0, body.GetProperty("offset").GetInt64());
        Assert.Equal("Published", body.GetProperty("status").GetString());
        Assert.Equal("Order 1234 has been placed", message.Content);
        Assert.Equal("order-service", message.Sender);
        Assert.Equal(MessagePublishedEvent.CurrentSchemaVersion, message.SchemaVersion);
    }

    [Theory]
    [InlineData("""{"content":"","sender":"order-service"}""")]
    [InlineData("""{"content":"   ","sender":"order-service"}""")]
    [InlineData("""{"content":"\t\n","sender":"order-service"}""")]
    [InlineData("""{"content":null,"sender":"order-service"}""")]
    [InlineData("""{"sender":"order-service"}""")]
    public async Task PostMessage_EmptyOrNullContent_Returns400WithContentError(string json)
    {
        using var client = CreateClient();

        using var response = await client.PostAsync(Endpoint, Json(json));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        var errors = (await ReadJsonAsync(response)).GetProperty("errors");
        Assert.True(errors.TryGetProperty("content", out _));
        AssertNothingPublished();
    }

    [Theory]
    [InlineData("{}", "content")]
    [InlineData("""{"content":"hello"}""", "sender")]
    [InlineData("""{"content":"hello","sender":""}""", "sender")]
    [InlineData("""{"content":123,"sender":"order-service"}""", "$.content")]
    [InlineData("""{"content":"hello","sender":["a","b"]}""", "$.sender")]
    [InlineData("""{"content":"hello","sender":"x" """, "$")]
    [InlineData("not json at all", "$")]
    [InlineData("[]", "$")]
    [InlineData("null", "body")]
    [InlineData("", "body")]
    public async Task PostMessage_MissingOrInvalidFields_Returns400ValidationProblem(string json, string expectedErrorKeyPrefix)
    {
        using var client = CreateClient();

        using var response = await client.PostAsync(Endpoint, Json(json));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        var body = await ReadJsonAsync(response);
        Assert.Equal(400, body.GetProperty("status").GetInt32());
        var errorKeys = body.GetProperty("errors").EnumerateObject().Select(e => e.Name).ToList();
        Assert.Contains(errorKeys, key => key.StartsWith(expectedErrorKeyPrefix, StringComparison.Ordinal));
        AssertNothingPublished();
    }

    [Fact]
    public async Task PostMessage_KafkaUnavailable_Returns503ProblemDetailsWithRetryAfter()
    {
        using var client = CreateClient();
        factory.Publisher
            .Setup(p => p.PublishAsync(It.IsAny<MessagePublishedEvent>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new MessagePublishException("Kafka did not acknowledge", new KafkaException(ErrorCode.Local_MsgTimedOut), ErrorCode.Local_MsgTimedOut));

        using var response = await client.PostAsync(Endpoint, Json("""{"content":"hello","sender":"order-service"}"""));

        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.NotNull(response.Headers.RetryAfter);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        var text = await response.Content.ReadAsStringAsync();
        var body = JsonDocument.Parse(text).RootElement;
        Assert.Equal("Message broker unavailable", body.GetProperty("title").GetString());
        Assert.False(string.IsNullOrEmpty(body.GetProperty("correlationId").GetString()));
        Assert.DoesNotContain("   at ", text, StringComparison.Ordinal);
    }

    [Fact]
    public async Task PostMessage_ContentAboveConfiguredLimit_Returns413()
    {
        using var client = CreateClient();

        using var response = await client.PostAsync(Endpoint, JsonBody(new string('a', 4001), "order-service"));

        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        var body = await ReadJsonAsync(response);
        Assert.Equal("Message too large", body.GetProperty("title").GetString());
        Assert.Contains("4000", body.GetProperty("detail").GetString(), StringComparison.Ordinal);
        AssertNothingPublished();
    }

    [Fact]
    public async Task PostMessage_ContentExactlyAtConfiguredLimit_Returns202()
    {
        using var client = CreateClient();

        using var response = await client.PostAsync(Endpoint, JsonBody(new string('a', 4000), "order-service"));

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Equal(4000, Assert.Single(factory.Published).Message.Content.Length);
    }

    [Fact]
    public async Task PostMessage_SerializedMessageAboveKafkaLimit_Returns413()
    {
        using var client = CreateClient();
        factory.Publisher
            .Setup(p => p.PublishAsync(It.IsAny<MessagePublishedEvent>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new MessageTooLargeException(2_000_000, 1_000_000));

        using var response = await client.PostAsync(Endpoint, Json("""{"content":"hello","sender":"order-service"}"""));

        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
    }

    [Theory]
    [InlineData("text/plain", "hello")]
    [InlineData("application/xml", "<message><content>hello</content></message>")]
    public async Task PostMessage_NonJsonContentType_Returns415(string mediaType, string payload)
    {
        using var client = CreateClient();

        using var response = await client.PostAsync(Endpoint, new StringContent(payload, Encoding.UTF8, mediaType));

        Assert.Equal(HttpStatusCode.UnsupportedMediaType, response.StatusCode);
        AssertNothingPublished();
    }

    [Theory]
    [InlineData("GET")]
    [InlineData("PUT")]
    [InlineData("DELETE")]
    public async Task Messages_UnsupportedHttpMethod_Returns405(string method)
    {
        using var client = CreateClient();
        using var request = new HttpRequestMessage(new HttpMethod(method), Endpoint) { Content = Json("{}") };

        using var response = await client.SendAsync(request);

        Assert.Equal(HttpStatusCode.MethodNotAllowed, response.StatusCode);
    }

    [Theory]
    [InlineData("नमस्ते दुनिया")]
    [InlineData("你好，世界")]
    [InlineData("emoji 👋🏽🚀")]
    [InlineData("<script>alert('x')</script>")]
    [InlineData("'; DROP TABLE Messages;--")]
    [InlineData("line1\nline2\ttab")]
    [InlineData("\"quotes\" and \\backslashes\\")]
    public async Task PostMessage_UnicodeAndSpecialCharacters_PublishesContentUnchanged(string content)
    {
        using var client = CreateClient();

        using var response = await client.PostAsync(Endpoint, JsonBody(content, "unicode-tester"));

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Equal(content, Assert.Single(factory.Published).Message.Content);
    }

    [Fact]
    public async Task PostMessage_MultipleSequentialRequests_AllAcceptedWithUniqueIds()
    {
        using var client = CreateClient();
        var messageIds = new List<Guid>();

        for (var i = 0; i < 20; i++)
        {
            using var response = await client.PostAsync(Endpoint, JsonBody($"message {i}", $"sender-{i % 4}"));
            Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
            messageIds.Add((await ReadJsonAsync(response)).GetProperty("messageId").GetGuid());
        }

        Assert.Equal(20, messageIds.Distinct().Count());
        Assert.Equal(20, factory.Published.Count);
    }

    [Fact]
    public async Task PostMessage_FiftyConcurrentRequests_AllAcceptedWithUniqueIds()
    {
        using var client = CreateClient();

        var responses = await Task.WhenAll(Enumerable.Range(0, 50).Select(i => client.PostAsync(Endpoint, JsonBody($"concurrent {i}", "load-tester"))));

        try
        {
            Assert.All(responses, r => Assert.Equal(HttpStatusCode.Accepted, r.StatusCode));
            var ids = await Task.WhenAll(responses.Select(async r => (await ReadJsonAsync(r)).GetProperty("messageId").GetGuid()));
            Assert.Equal(50, ids.Distinct().Count());
        }
        finally
        {
            foreach (var response in responses)
            {
                response.Dispose();
            }
        }
    }

    [Fact]
    public async Task PostMessage_WithCorrelationIdHeader_EchoesItAndForwardsItToKafka()
    {
        using var client = CreateClient();
        using var request = new HttpRequestMessage(HttpMethod.Post, Endpoint) { Content = Json("""{"content":"hello","sender":"s"}""") };
        request.Headers.Add("X-Correlation-ID", "corr-test-123");

        using var response = await client.SendAsync(request);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Equal("corr-test-123", response.Headers.GetValues("X-Correlation-ID").Single());
        Assert.Equal("corr-test-123", Assert.Single(factory.Published).CorrelationId);
    }

    [Fact]
    public async Task PostMessage_WithoutCorrelationIdHeader_GeneratesOne()
    {
        using var client = CreateClient();

        using var response = await client.PostAsync(Endpoint, Json("""{"content":"hello","sender":"s"}"""));

        var generated = response.Headers.GetValues("X-Correlation-ID").Single();
        Assert.True(Guid.TryParse(generated, out _));
        Assert.Equal(generated, Assert.Single(factory.Published).CorrelationId);
    }

    [Fact]
    public async Task PostMessage_UnexpectedException_Returns500WithoutInternalDetails()
    {
        using var client = CreateClient();
        factory.Publisher
            .Setup(p => p.PublishAsync(It.IsAny<MessagePublishedEvent>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("internal secret detail"));

        using var response = await client.PostAsync(Endpoint, Json("""{"content":"hello","sender":"s"}"""));

        Assert.Equal(HttpStatusCode.InternalServerError, response.StatusCode);
        var text = await response.Content.ReadAsStringAsync();
        Assert.DoesNotContain("internal secret detail", text, StringComparison.Ordinal);
        Assert.DoesNotContain("   at ", text, StringComparison.Ordinal);
        Assert.Equal("Unexpected error", JsonDocument.Parse(text).RootElement.GetProperty("title").GetString());
    }

    [Fact]
    public async Task PostMessage_SameIdempotencyKeyTwice_PublishesOnceAndReplaysResponse()
    {
        using var client = CreateClient();
        var key = $"key-{Guid.NewGuid():N}";

        using var first = await client.SendAsync(WithIdempotencyKey(key, """{"content":"hello","sender":"s"}"""));
        using var second = await client.SendAsync(WithIdempotencyKey(key, """{"content":"hello","sender":"s"}"""));

        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);
        Assert.Equal(HttpStatusCode.Accepted, second.StatusCode);
        Assert.Equal(
            (await ReadJsonAsync(first)).GetProperty("messageId").GetGuid(),
            (await ReadJsonAsync(second)).GetProperty("messageId").GetGuid());
        Assert.False(first.Headers.Contains("Idempotent-Replayed"));
        Assert.Equal("true", second.Headers.GetValues("Idempotent-Replayed").Single());
        Assert.Single(factory.Published);
    }

    [Fact]
    public async Task PostMessage_IdempotencyKeyReusedWithDifferentPayload_Returns422()
    {
        using var client = CreateClient();
        var key = $"key-{Guid.NewGuid():N}";

        using var first = await client.SendAsync(WithIdempotencyKey(key, """{"content":"first","sender":"s"}"""));
        using var second = await client.SendAsync(WithIdempotencyKey(key, """{"content":"second","sender":"s"}"""));

        Assert.Equal(HttpStatusCode.UnprocessableEntity, second.StatusCode);
        Assert.Single(factory.Published);
    }

    [Fact]
    public async Task PostMessage_InvalidIdempotencyKey_Returns400()
    {
        using var client = CreateClient();

        using var response = await client.SendAsync(WithIdempotencyKey("has space", """{"content":"hello","sender":"s"}"""));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        AssertNothingPublished();
    }

    [Fact]
    public async Task GetHealth_KafkaUnreachable_Returns503Unhealthy()
    {
        using var client = CreateClient();

        using var response = await client.GetAsync("/health");

        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        var body = await ReadJsonAsync(response);
        Assert.Equal("Unhealthy", body.GetProperty("status").GetString());
        Assert.Equal("kafka", body.GetProperty("checks")[0].GetProperty("name").GetString());
    }

    [Fact]
    public async Task GetOpenApiDocument_InDevelopment_DescribesMessagesEndpoint()
    {
        using var developmentFactory = CreateDevelopmentFactory();
        using var client = developmentFactory.CreateClient();

        using var response = await client.GetAsync("/openapi/v1.json");

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var document = await response.Content.ReadAsStringAsync();
        Assert.Contains("/api/messages", document, StringComparison.Ordinal);
        Assert.Contains("\"202\"", document, StringComparison.Ordinal);
    }

    [Fact]
    public async Task GetOpenApiDocument_PublishOperation_DescribesRequiredExampleBodyAndBothHeaders()
    {
        using var developmentFactory = CreateDevelopmentFactory();
        using var client = developmentFactory.CreateClient();

        using var document = JsonDocument.Parse(await client.GetStringAsync("/openapi/v1.json"));

        var operation = document.RootElement.GetProperty("paths").GetProperty(Endpoint).GetProperty("post");
        var body = operation.GetProperty("requestBody");
        Assert.True(body.GetProperty("required").GetBoolean());
        Assert.Equal("The message to publish.", body.GetProperty("description").GetString());
        var schema = body.GetProperty("content").GetProperty("application/json").GetProperty("schema");
        Assert.Equal("#/components/schemas/PublishMessageRequest", schema.GetProperty("$ref").GetString());
        var properties = document.RootElement.GetProperty("components").GetProperty("schemas")
            .GetProperty("PublishMessageRequest").GetProperty("properties");
        Assert.Equal("Order 1234 has been placed", properties.GetProperty("content").GetProperty("examples")[0].GetString());
        Assert.Equal("order-service", properties.GetProperty("sender").GetProperty("examples")[0].GetString());
        var headers = operation.GetProperty("parameters").EnumerateArray()
            .Where(parameter => parameter.GetProperty("in").GetString() == "header")
            .ToDictionary(parameter => parameter.GetProperty("name").GetString()!, parameter => parameter.GetProperty("description").GetString());
        Assert.Contains("original result", headers["Idempotency-Key"], StringComparison.Ordinal);
        Assert.Contains("generated when missing", headers["X-Correlation-ID"], StringComparison.Ordinal);
    }

    private WebApplicationFactory<Program> CreateDevelopmentFactory() =>
        factory.WithWebHostBuilder(builder =>
        {
            builder.UseEnvironment("Development");
            builder.ConfigureAppConfiguration((_, configuration) =>
                configuration.AddInMemoryCollection(new Dictionary<string, string?> { ["FileLogging:Enabled"] = "false" }));
        });

    private HttpClient CreateClient()
    {
        factory.ResetPublisher();
        return factory.CreateClient();
    }

    private void AssertNothingPublished() =>
        factory.Publisher.Verify(p => p.PublishAsync(It.IsAny<MessagePublishedEvent>(), It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);

    private static StringContent Json(string json) => new(json, Encoding.UTF8, "application/json");

    private static StringContent JsonBody(string content, string sender) => Json(JsonSerializer.Serialize(new { content, sender }));

    private static HttpRequestMessage WithIdempotencyKey(string key, string json)
    {
        var request = new HttpRequestMessage(HttpMethod.Post, Endpoint) { Content = Json(json) };
        request.Headers.Add("Idempotency-Key", key);
        return request;
    }

    private static async Task<JsonElement> ReadJsonAsync(HttpResponseMessage response)
    {
        using var document = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return document.RootElement.Clone();
    }
}
