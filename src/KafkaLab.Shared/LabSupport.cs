using Microsoft.Extensions.Configuration;

namespace KafkaLab.Shared;

public sealed class KafkaSettings
{
    // All three brokers: if one is down at startup the client can still bootstrap from another.
    public string BootstrapServers { get; set; } = "localhost:9092,localhost:9094,localhost:9096";
}

public static class LabConfig
{
    /// <summary>
    /// Precedence (lowest to highest): appsettings.json, environment variables (Section__Key),
    /// command line. Lets you tweak experiments from the shell without editing files.
    /// </summary>
    public static IConfigurationRoot Build(string[] args, IDictionary<string, string> switchMappings) =>
        new ConfigurationBuilder()
            .SetBasePath(AppContext.BaseDirectory)
            .AddJsonFile("appsettings.json", optional: true)
            .AddEnvironmentVariables()
            .AddCommandLine(args, switchMappings)
            .Build();

    public static KafkaSettings GetKafka(IConfiguration config) =>
        config.GetSection("Kafka").Get<KafkaSettings>() ?? new KafkaSettings();
}

/// <summary>Tiny colourised console logger. Serialised with a lock because Kafka callbacks arrive on other threads.</summary>
public static class LabLog
{
    private static readonly object Gate = new();

    public static void Info(string tag, string message) => Write(tag, message, null);
    public static void Ok(string tag, string message) => Write(tag, message, ConsoleColor.Green);
    public static void Warn(string tag, string message) => Write(tag, message, ConsoleColor.Yellow);
    public static void Error(string tag, string message) => Write(tag, message, ConsoleColor.Red);
    public static void Event(string tag, string message) => Write(tag, message, ConsoleColor.Cyan);

    private static void Write(string tag, string message, ConsoleColor? colour)
    {
        lock (Gate)
        {
            var previous = Console.ForegroundColor;
            if (colour is { } c) Console.ForegroundColor = c;
            Console.WriteLine($"{DateTime.Now:HH:mm:ss.fff} [{tag}] {message}");
            Console.ForegroundColor = previous;
        }
    }
}
