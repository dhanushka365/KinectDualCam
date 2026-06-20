namespace KinectStream.Api.Configuration;

public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    public string BootstrapServers { get; set; } = "localhost:9092";
    public string ConsumerGroupId { get; set; } = "kinect-stream-api";
    public int MaxDevices { get; set; } = 2;
}
