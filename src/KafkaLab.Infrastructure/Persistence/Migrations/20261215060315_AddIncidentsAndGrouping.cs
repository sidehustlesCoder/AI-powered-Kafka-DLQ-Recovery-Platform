using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace KafkaLab.Infrastructure.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class AddIncidentsAndGrouping : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateTable(
                name: "incident_messages",
                columns: table => new
                {
                    incident_id = table.Column<string>(type: "character varying(32)", maxLength: 32, nullable: false),
                    failure_id = table.Column<string>(type: "character varying(64)", maxLength: 64, nullable: false),
                    added_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_incident_messages", x => new { x.incident_id, x.failure_id });
                });

            migrationBuilder.CreateTable(
                name: "incidents",
                columns: table => new
                {
                    id = table.Column<string>(type: "character varying(32)", maxLength: 32, nullable: false),
                    fingerprint = table.Column<string>(type: "character varying(64)", maxLength: 64, nullable: false),
                    source_topic = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: false),
                    consumer_group = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: true),
                    error_type = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: true),
                    normalized_message = table.Column<string>(type: "text", nullable: false),
                    payload_shape = table.Column<string>(type: "character varying(512)", maxLength: 512, nullable: false),
                    status = table.Column<string>(type: "character varying(32)", maxLength: 32, nullable: false),
                    version = table.Column<int>(type: "integer", nullable: false),
                    message_count = table.Column<int>(type: "integer", nullable: false),
                    first_seen = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    last_seen = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    created_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                    updated_at = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_incidents", x => x.id);
                });

            migrationBuilder.CreateIndex(
                name: "IX_incident_messages_failure_id",
                table: "incident_messages",
                column: "failure_id",
                unique: true);

            migrationBuilder.CreateIndex(
                name: "IX_incidents_fingerprint",
                table: "incidents",
                column: "fingerprint",
                unique: true,
                filter: "status NOT IN ('Completed', 'Rejected', 'Failed')");

            migrationBuilder.CreateIndex(
                name: "IX_incidents_status",
                table: "incidents",
                column: "status");
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "incident_messages");

            migrationBuilder.DropTable(
                name: "incidents");
        }
    }
}
