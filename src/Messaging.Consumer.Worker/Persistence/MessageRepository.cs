using Microsoft.EntityFrameworkCore;

namespace Messaging.Consumer.Worker.Persistence;

public enum SaveResult
{
    Inserted,
    Duplicate,
}

public interface IMessageRepository
{
    /// <summary>Inserts the message, or returns <see cref="SaveResult.Duplicate"/> when its MessageId is already stored.</summary>
    Task<SaveResult> AddAsync(MessageEntity message, CancellationToken cancellationToken);
}

/// <summary>
/// Idempotent insert. The unique constraint on <c>MessageId</c> is the final safeguard: a repeated or concurrent
/// delivery of the same message fails with a unique-key violation, which is reported as a duplicate.
/// </summary>
public sealed class MessageRepository(MessagesDbContext dbContext) : IMessageRepository
{
    public async Task<SaveResult> AddAsync(MessageEntity message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        dbContext.Messages.Add(message);
        try
        {
            // A single-row SaveChanges runs in one transaction: the row is either fully stored or not at all.
            await dbContext.SaveChangesAsync(cancellationToken);
            return SaveResult.Inserted;
        }
        catch (DbUpdateException ex) when (SqlErrorCodes.IsUniqueKeyViolation(ex))
        {
            dbContext.Entry(message).State = EntityState.Detached;
            return SaveResult.Duplicate;
        }
    }
}
