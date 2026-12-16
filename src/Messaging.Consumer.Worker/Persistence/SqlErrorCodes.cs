using System.Collections.Frozen;
using Microsoft.Data.SqlClient;

namespace Messaging.Consumer.Worker.Persistence;

/// <summary>SQL Server error numbers that decide how a database failure is handled.</summary>
public static class SqlErrorCodes
{
    /// <summary>Violation of a UNIQUE constraint (the <c>UQ_Messages_MessageId</c> constraint).</summary>
    public const int UniqueConstraintViolation = 2627;

    /// <summary>Duplicate key in a unique index.</summary>
    public const int UniqueIndexViolation = 2601;

    /// <summary>Errors caused by the data itself; retrying the same message can never succeed.</summary>
    private static readonly FrozenSet<int> PermanentDataErrors = new[]
    {
        515,  // Cannot insert NULL into a NOT NULL column
        547,  // CHECK or FOREIGN KEY constraint violation
        2628, // String or binary data would be truncated (SQL Server 2019 and later)
        8152, // String or binary data would be truncated (earlier versions)
        8114, // Error converting data type
        245,  // Conversion failed
        241,  // Conversion failed when converting date and/or time
        242,  // Out-of-range datetime value
        8115, // Arithmetic overflow
    }.ToFrozenSet();

    public static SqlException? FindSqlException(Exception? exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is SqlException sqlException)
            {
                return sqlException;
            }
        }

        return null;
    }

    public static bool IsUniqueKeyViolation(Exception exception) =>
        FindSqlException(exception) is { } sqlException
        && sqlException.Errors.Cast<SqlError>().Any(e => e.Number is UniqueConstraintViolation or UniqueIndexViolation);

    public static bool IsPermanentDataError(SqlException exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return exception.Errors.Cast<SqlError>().Any(e => IsPermanentDataError(e.Number));
    }

    public static bool IsPermanentDataError(int errorNumber) => PermanentDataErrors.Contains(errorNumber);
}
