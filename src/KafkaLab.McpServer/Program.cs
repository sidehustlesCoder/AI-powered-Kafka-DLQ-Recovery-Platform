using KafkaLab.Infrastructure;
using KafkaLab.McpServer.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddKafkaOptions(builder.Configuration);
builder.Services.AddRecoveryDatabase(builder.Configuration);
builder.Services.AddScoped<IKafkaInvestigationService, KafkaInvestigationService>();
builder.Services.AddScoped<IDlqGroupQueryService, DlqGroupQueryService>();
builder.Services.AddHealthChecks();

builder.Services
    .AddMcpServer(options =>
    {
        options.ServerInfo = new()
        {
            Name = "KafkaLab.McpServer",
            Version = "1.0.0",
        };
    })
    .WithHttpTransport(options =>
    {
        options.Stateless = true;
    })
    .WithToolsFromAssembly();

var app = builder.Build();

app.MapHealthChecks("/health/live");
app.MapMcp("/mcp");

app.Run();

// Expose Program for WebApplicationFactory in integration tests.
public partial class Program;
