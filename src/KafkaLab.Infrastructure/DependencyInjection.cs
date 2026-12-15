using KafkaLab.Infrastructure.Kafka;
using KafkaLab.Infrastructure.Options;
using KafkaLab.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace KafkaLab.Infrastructure;

public static class DependencyInjection
{
    public static IServiceCollection AddKafkaOptions(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<KafkaOptions>()
            .Bind(configuration.GetSection(KafkaOptions.SectionName))
            .ValidateDataAnnotations()
            .ValidateOnStart();

        services.AddSingleton<IKafkaClientFactory, KafkaClientFactory>();
        return services;
    }

    public static IServiceCollection AddRecoveryDatabase(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<DatabaseOptions>()
            .Bind(configuration.GetSection(DatabaseOptions.SectionName))
            .ValidateDataAnnotations()
            .ValidateOnStart();

        services.AddDbContext<RecoveryDbContext>((sp, opts) =>
        {
            var db = sp.GetRequiredService<IOptions<DatabaseOptions>>().Value;
            opts.UseNpgsql(db.ConnectionString);
        });

        return services;
    }
}
