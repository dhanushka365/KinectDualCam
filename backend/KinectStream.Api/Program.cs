using KinectStream.Api.Configuration;
using KinectStream.Api.Hubs;
using KinectStream.Api.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection(KafkaOptions.SectionName));
builder.Services.AddSignalR();
builder.Services.AddHostedService<KafkaStreamConsumerService>();
builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
    {
        policy.WithOrigins(
                builder.Configuration.GetSection("Cors:Origins").Get<string[]>()
                ?? ["http://localhost:3000"])
            .AllowAnyHeader()
            .AllowAnyMethod()
            .AllowCredentials();
    });
});

var app = builder.Build();

app.UseCors();
app.MapGet("/api/health", () => Results.Ok(new { status = "ok", service = "KinectStream.Api" }));
app.MapHub<StreamHub>("/hubs/stream");

app.Run();
