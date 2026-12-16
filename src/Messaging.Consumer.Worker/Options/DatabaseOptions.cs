using System.ComponentModel.DataAnnotations;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;

namespace Messaging.Consumer.Worker.Options;

/// <summary>SQL Server settings. The connection string comes from <c>ConnectionStrings:MessagesDb</c>.</summary>
public sealed class DatabaseOptions
{
    public const string SectionName = "Database";
    public const string ConnectionStringName = "MessagesDb";

    [Required(ErrorMessage = "ConnectionStrings:MessagesDb is required. Set it with 'dotnet user-secrets' or the ConnectionStrings__MessagesDb environment variable.")]
    public string ConnectionString { get; set; } = string.Empty;

    [Range(1, 600)]
    public int CommandTimeoutSeconds { get; set; } = 30;
}

/// <summary>Fails fast at startup when the connection string cannot be parsed.</summary>
public sealed class DatabaseOptionsValidator : IValidateOptions<DatabaseOptions>
{
    public ValidateOptionsResult Validate(string? name, DatabaseOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            return ValidateOptionsResult.Skip;
        }

        try
        {
            _ = new SqlConnectionStringBuilder(options.ConnectionString);
            return ValidateOptionsResult.Success;
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or InvalidOperationException)
        {
            // Never echo the value: it may contain a password.
            return ValidateOptionsResult.Fail("ConnectionStrings:MessagesDb is not a valid SQL Server connection string.");
        }
    }
}
