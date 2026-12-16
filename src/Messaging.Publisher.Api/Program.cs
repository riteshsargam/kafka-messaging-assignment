using Messaging.Publisher.Api.ErrorHandling;
using Messaging.Publisher.Api.Extensions;
using Messaging.Publisher.Api.Health;
using Messaging.Publisher.Api.Logging;
using Messaging.Publisher.Api.Middleware;
using Messaging.Publisher.Api.OpenApi;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Serilog;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSerilog((services, loggerConfiguration) =>
    loggerConfiguration.ConfigurePublisherLogging(services.GetRequiredService<IConfiguration>()));

builder.Services.AddControllers();
builder.Services.AddOpenApi(options => options.AddOperationTransformer<PublishMessageOperationTransformer>());
builder.Services.AddProblemDetails(options =>
    options.CustomizeProblemDetails = context =>
        context.ProblemDetails.Extensions["correlationId"] = context.HttpContext.GetCorrelationId());
builder.Services.AddExceptionHandler<GlobalExceptionHandler>();
builder.Services.AddPublisherServices(builder.Configuration);

var app = builder.Build();

app.UseMiddleware<CorrelationIdMiddleware>();
app.UseSerilogRequestLogging(options =>
    options.EnrichDiagnosticContext = (diagnosticContext, httpContext) =>
        diagnosticContext.Set("CorrelationId", httpContext.GetCorrelationId()));
app.UseExceptionHandler();
app.UseStatusCodePages();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
    app.UseSwaggerUI(options =>
    {
        options.SwaggerEndpoint("/openapi/v1.json", "Messaging Publisher API v1");
        options.RoutePrefix = "swagger";
    });
}

if (app.Environment.IsProduction())
{
    app.UseHsts();
    app.UseHttpsRedirection();
}

app.MapControllers();
app.MapHealthChecks("/health", new HealthCheckOptions { ResponseWriter = HealthCheckResponseWriter.WriteAsync });

await app.RunAsync();

/// <summary>Entry point; partial so tests can host the API with <c>WebApplicationFactory&lt;Program&gt;</c>.</summary>
public partial class Program;
