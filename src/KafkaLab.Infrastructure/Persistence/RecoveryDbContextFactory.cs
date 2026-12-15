using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace KafkaLab.Infrastructure.Persistence;

/// <summary>Used by <c>dotnet ef migrations</c> at design time.</summary>
public sealed class RecoveryDbContextFactory : IDesignTimeDbContextFactory<RecoveryDbContext>
{
    public RecoveryDbContext CreateDbContext(string[] args)
    {
        var conn = Environment.GetEnvironmentVariable("Database__ConnectionString")
                   ?? "Host=localhost;Port=5432;Database=kafkalab_recovery;Username=kafkalab;Password=kafkalab_dev";

        var options = new DbContextOptionsBuilder<RecoveryDbContext>()
            .UseNpgsql(conn)
            .Options;

        return new RecoveryDbContext(options);
    }
}
