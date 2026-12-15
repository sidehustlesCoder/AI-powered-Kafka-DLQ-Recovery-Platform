using KafkaLab.Agent.Options;
using KafkaLab.Agent.Services;
using KafkaLab.Infrastructure;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddOptions<AgentOptions>()
    .Bind(builder.Configuration.GetSection(AgentOptions.SectionName))
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddRecoveryDatabase(builder.Configuration);
builder.Services.AddScoped<IFailureGroupingService, FailureGroupingService>();
builder.Services.AddSingleton<IMcpDlqClient, McpDlqClient>();
builder.Services.AddSingleton<DlqIngestionCoordinator>();
builder.Services.AddHostedService<AgentWorker>();

await builder.Build().RunAsync();
