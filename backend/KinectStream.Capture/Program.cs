using KinectStream.Capture.Configuration;
using KinectStream.Capture.Services;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.Configure<CaptureOptions>(builder.Configuration.GetSection(CaptureOptions.SectionName));
builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection(KafkaOptions.SectionName));
builder.Services.AddSingleton<KafkaFrameProducer>();
builder.Services.AddHostedService<DualKinectCaptureService>();

var host = builder.Build();
host.Run();
