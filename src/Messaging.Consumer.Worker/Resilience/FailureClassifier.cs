using System.Data.Common;
using System.Net.Sockets;
using Confluent.Kafka;
using Messaging.Consumer.Worker.Persistence;
using Microsoft.Data.SqlClient;

namespace Messaging.Consumer.Worker.Resilience;

public enum FailureKind
{
    /// <summary>The infrastructure is temporarily unavailable: retry the same message until it succeeds; never skip it.</summary>
    Transient,

    /// <summary>The data can never be stored: move the message to the dead-letter topic.</summary>
    Permanent,

    /// <summary>Unexpected error (probably a bug): retry a limited number of times, then dead-letter.</summary>
    Unknown,
}

public interface IFailureClassifier
{
    FailureKind Classify(Exception exception);
}

/// <summary>Classifies processing failures by walking the exception and its inner exceptions.</summary>
public sealed class FailureClassifier : IFailureClassifier
{
    public FailureKind Classify(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        foreach (var current in Enumerate(exception))
        {
            switch (current)
            {
                // Data errors (constraint, truncation, conversion) are permanent. Everything else from SQL Server
                // (server down, timeout, deadlock, login failure, database offline) is retried, so nothing is lost.
                case SqlException sqlException:
                    return SqlErrorCodes.IsPermanentDataError(sqlException) ? FailureKind.Permanent : FailureKind.Transient;
                case DbException:
                case TimeoutException:
                case SocketException:
                case IOException:
                    return FailureKind.Transient;
                case KafkaException kafkaException:
                    return kafkaException.Error.IsFatal ? FailureKind.Unknown : FailureKind.Transient;
            }
        }

        return FailureKind.Unknown;
    }

    private static IEnumerable<Exception> Enumerate(Exception root)
    {
        var pending = new Stack<Exception>();
        pending.Push(root);
        while (pending.Count > 0)
        {
            var current = pending.Pop();
            yield return current;

            if (current is AggregateException aggregate)
            {
                foreach (var inner in aggregate.InnerExceptions)
                {
                    pending.Push(inner);
                }
            }
            else if (current.InnerException is not null)
            {
                pending.Push(current.InnerException);
            }
        }
    }
}
