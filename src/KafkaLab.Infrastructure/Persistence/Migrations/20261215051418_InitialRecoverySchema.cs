using System;
using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql.EntityFrameworkCore.PostgreSQL.Metadata;

#nullable disable

namespace KafkaLab.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class InitialRecoverySchema : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateTable(
                name: "audit_events",
                columns: table => new
                {
                    id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                    actor = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: false),
                    action = table.Column<string>(type: "character varying(128)", maxLength: 128, nullable: false),
                    entity_type = table.Column<string>(type: "character varying(128)", maxLength: 128, nullable: false),
                    entity_id = table.Column<string>(type: "character varying(128)", maxLength: 128, nullable: false),
                    data = table.Column<string>(type: "jsonb", nullable: false),
                    occurred_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_audit_events", x => x.id);
                });

            migrationBuilder.CreateTable(
                name: "dlq_messages",
                columns: table => new
                {
                    failure_id = table.Column<string>(type: "character varying(64)", maxLength: 64, nullable: false),
                    dlq_topic = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: false),
                    dlq_partition = table.Column<int>(type: "integer", nullable: false),
                    dlq_offset = table.Column<long>(type: "bigint", nullable: false),
                    kafka_key = table.Column<string>(type: "character varying(512)", maxLength: 512, nullable: true),
                    payload = table.Column<byte[]>(type: "bytea", nullable: false),
                    headers = table.Column<string>(type: "jsonb", nullable: false),
                    error_type = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: true),
                    error_type_full = table.Column<string>(type: "character varying(512)", maxLength: 512, nullable: true),
                    error_message_raw = table.Column<string>(type: "text", nullable: true),
                    error_message_normalized = table.Column<string>(type: "text", nullable: true),
                    source_topic = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: false),
                    source_partition = table.Column<int>(type: "integer", nullable: false),
                    source_offset = table.Column<long>(type: "bigint", nullable: false),
                    source_timestamp = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true),
                    retry_count = table.Column<int>(type: "integer", nullable: false),
                    failed_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    consumer_group = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: true),
                    fingerprint = table.Column<string>(type: "character varying(64)", maxLength: 64, nullable: true),
                    lineage_root_id = table.Column<string>(type: "character varying(64)", maxLength: 64, nullable: false),
                    replay_generation = table.Column<int>(type: "integer", nullable: false),
                    status = table.Column<string>(type: "character varying(32)", maxLength: 32, nullable: false),
                    ingested_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_dlq_messages", x => x.failure_id);
                });

            migrationBuilder.CreateIndex(
                name: "IX_audit_events_entity_type_entity_id",
                table: "audit_events",
                columns: new[] { "entity_type", "entity_id" });

            migrationBuilder.CreateIndex(
                name: "IX_dlq_messages_dlq_topic_dlq_partition_dlq_offset",
                table: "dlq_messages",
                columns: new[] { "dlq_topic", "dlq_partition", "dlq_offset" },
                unique: true);

            migrationBuilder.CreateIndex(
                name: "IX_dlq_messages_fingerprint",
                table: "dlq_messages",
                column: "fingerprint");

            migrationBuilder.CreateIndex(
                name: "IX_dlq_messages_status",
                table: "dlq_messages",
                column: "status");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "audit_events");

            migrationBuilder.DropTable(
                name: "dlq_messages");
        }
    }
}
