using KafkaLab.Domain;
using KafkaLab.Domain.Incidents;
using Microsoft.EntityFrameworkCore;

namespace KafkaLab.Infrastructure.Persistence;

public sealed class RecoveryDbContext(DbContextOptions<RecoveryDbContext> options) : DbContext(options)
{
    public DbSet<DlqMessageRecord> DlqMessages => Set<DlqMessageRecord>();
    public DbSet<AuditEventRecord> AuditEvents => Set<AuditEventRecord>();
    public DbSet<IncidentRecord> Incidents => Set<IncidentRecord>();
    public DbSet<IncidentMessageRecord> IncidentMessages => Set<IncidentMessageRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<DlqMessageRecord>(b =>
        {
            b.ToTable("dlq_messages");
            b.HasKey(x => x.FailureId);
            b.Property(x => x.FailureId).HasColumnName("failure_id").HasMaxLength(64);
            b.Property(x => x.DlqTopic).HasColumnName("dlq_topic").HasMaxLength(255).IsRequired();
            b.Property(x => x.DlqPartition).HasColumnName("dlq_partition");
            b.Property(x => x.DlqOffset).HasColumnName("dlq_offset");
            b.Property(x => x.KafkaKey).HasColumnName("kafka_key").HasMaxLength(512);
            b.Property(x => x.Payload).HasColumnName("payload").IsRequired();
            b.Property(x => x.HeadersJson).HasColumnName("headers").HasColumnType("jsonb").IsRequired();
            b.Property(x => x.ErrorType).HasColumnName("error_type").HasMaxLength(255);
            b.Property(x => x.ErrorTypeFull).HasColumnName("error_type_full").HasMaxLength(512);
            b.Property(x => x.ErrorMessageRaw).HasColumnName("error_message_raw");
            b.Property(x => x.ErrorMessageNormalized).HasColumnName("error_message_normalized");
            b.Property(x => x.SourceTopic).HasColumnName("source_topic").HasMaxLength(255).IsRequired();
            b.Property(x => x.SourcePartition).HasColumnName("source_partition");
            b.Property(x => x.SourceOffset).HasColumnName("source_offset");
            b.Property(x => x.SourceTimestamp).HasColumnName("source_timestamp");
            b.Property(x => x.RetryCount).HasColumnName("retry_count");
            b.Property(x => x.FailedAt).HasColumnName("failed_at");
            b.Property(x => x.ConsumerGroup).HasColumnName("consumer_group").HasMaxLength(255);
            b.Property(x => x.Fingerprint).HasColumnName("fingerprint").HasMaxLength(64);
            b.Property(x => x.LineageRootId).HasColumnName("lineage_root_id").HasMaxLength(64).IsRequired();
            b.Property(x => x.ReplayGeneration).HasColumnName("replay_generation");
            b.Property(x => x.Status).HasColumnName("status").HasConversion<string>().HasMaxLength(32);
            b.Property(x => x.IngestedAt).HasColumnName("ingested_at");

            b.HasIndex(x => new { x.DlqTopic, x.DlqPartition, x.DlqOffset }).IsUnique();
            b.HasIndex(x => x.Fingerprint);
            b.HasIndex(x => x.Status);
        });

        modelBuilder.Entity<AuditEventRecord>(b =>
        {
            b.ToTable("audit_events");
            b.HasKey(x => x.Id);
            b.Property(x => x.Id).HasColumnName("id").UseIdentityByDefaultColumn();
            b.Property(x => x.Actor).HasColumnName("actor").HasMaxLength(255).IsRequired();
            b.Property(x => x.Action).HasColumnName("action").HasMaxLength(128).IsRequired();
            b.Property(x => x.EntityType).HasColumnName("entity_type").HasMaxLength(128).IsRequired();
            b.Property(x => x.EntityId).HasColumnName("entity_id").HasMaxLength(128).IsRequired();
            b.Property(x => x.DataJson).HasColumnName("data").HasColumnType("jsonb").IsRequired();
            b.Property(x => x.OccurredAt).HasColumnName("occurred_at");

            b.HasIndex(x => new { x.EntityType, x.EntityId });
        });

        modelBuilder.Entity<IncidentRecord>(b =>
        {
            b.ToTable("incidents");
            b.HasKey(x => x.Id);
            b.Property(x => x.Id).HasColumnName("id").HasMaxLength(32);
            b.Property(x => x.Fingerprint).HasColumnName("fingerprint").HasMaxLength(64).IsRequired();
            b.Property(x => x.SourceTopic).HasColumnName("source_topic").HasMaxLength(255).IsRequired();
            b.Property(x => x.ConsumerGroup).HasColumnName("consumer_group").HasMaxLength(255);
            b.Property(x => x.ErrorType).HasColumnName("error_type").HasMaxLength(255);
            b.Property(x => x.NormalizedMessage).HasColumnName("normalized_message").IsRequired();
            b.Property(x => x.PayloadShape).HasColumnName("payload_shape").HasMaxLength(512).IsRequired();
            b.Property(x => x.Status).HasColumnName("status").HasConversion<string>().HasMaxLength(32);
            b.Property(x => x.Version).HasColumnName("version").IsConcurrencyToken();
            b.Property(x => x.MessageCount).HasColumnName("message_count");
            b.Property(x => x.FirstSeen).HasColumnName("first_seen");
            b.Property(x => x.LastSeen).HasColumnName("last_seen");
            b.Property(x => x.CreatedAt).HasColumnName("created_at");
            b.Property(x => x.UpdatedAt).HasColumnName("updated_at");

            b.HasIndex(x => x.Fingerprint)
                .IsUnique()
                .HasFilter("status NOT IN ('Completed', 'Rejected', 'Failed')");
            b.HasIndex(x => x.Status);
        });

        modelBuilder.Entity<IncidentMessageRecord>(b =>
        {
            b.ToTable("incident_messages");
            b.HasKey(x => new { x.IncidentId, x.FailureId });
            b.Property(x => x.IncidentId).HasColumnName("incident_id").HasMaxLength(32);
            b.Property(x => x.FailureId).HasColumnName("failure_id").HasMaxLength(64);
            b.Property(x => x.AddedAt).HasColumnName("added_at");

            b.HasIndex(x => x.FailureId).IsUnique();
        });
    }
}
