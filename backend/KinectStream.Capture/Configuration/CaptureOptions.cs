namespace KinectStream.Capture.Configuration;

public sealed class CaptureOptions
{
    public const string SectionName = "Capture";

    public bool UseMockMode { get; set; }
    public int TargetFps { get; set; } = 15;
    public int DeviceOpenDelayMs { get; set; } = 2000;
    public int MaxDevices { get; set; } = 2;
    public int JpegQuality { get; set; } = 75;
    public int ColorWidth { get; set; } = 1280;
    public int ColorHeight { get; set; } = 720;
}

public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    public string BootstrapServers { get; set; } = "localhost:9092";
}
