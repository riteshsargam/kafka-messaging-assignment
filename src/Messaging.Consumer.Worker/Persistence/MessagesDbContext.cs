using Messaging.Contracts;
using Microsoft.EntityFrameworkCore;

namespace Messaging.Consumer.Worker.Persistence;

/// <summary>A row of <c>dbo.Messages</c>.</summary>
public sealed class MessageEntity
{
    public long Id { get; set; }

    public Guid MessageId { get; set; }

    public string Content { get; set; } = string.Empty;

    public string Sender { get; set; } = string.Empty;

    public string? CorrelationId { get; set; }

    public string KafkaTopic { get; set; } = string.Empty;

    public int KafkaPartition { get; set; }

    public long KafkaOffset { get; set; }

    public DateTime CreatedAtUtc { get; set; }

    public DateTime ConsumedAtUtc { get; set; }
}

/// <summary>
/// Maps <see cref="MessageEntity"/> to the existing table. The schema is owned by
/// <c>database/CreateMessagesTable.sql</c> (no EF migrations), so this mapping must match that script.
/// </summary>
public sealed class MessagesDbContext(DbContextOptions<MessagesDbContext> options) : DbContext(options)
{
    public const int MaxKafkaTopicLength = 249;

    public DbSet<MessageEntity> Messages => Set<MessageEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        var message = modelBuilder.Entity<MessageEntity>();
        message.ToTable("Messages", "dbo");
        message.HasKey(m => m.Id).HasName("PK_Messages");
        message.Property(m => m.Id).UseIdentityColumn();
        message.HasIndex(m => m.MessageId).IsUnique().HasDatabaseName("UQ_Messages_MessageId");
        message.Property(m => m.Content).HasMaxLength(MessageContractLimits.MaxContentLength).IsRequired();
        message.Property(m => m.Sender).HasMaxLength(MessageContractLimits.MaxSenderLength).IsRequired();
        message.Property(m => m.CorrelationId).HasMaxLength(MessageContractLimits.MaxCorrelationIdLength);
        message.Property(m => m.KafkaTopic).HasMaxLength(MaxKafkaTopicLength).IsRequired();
        message.Property(m => m.CreatedAtUtc).HasColumnType("datetime2(7)");
        message.Property(m => m.ConsumedAtUtc).HasColumnType("datetime2(7)");
    }
}
