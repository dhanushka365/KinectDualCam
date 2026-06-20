namespace KinectStream.Shared;

public static class KafkaTopics
{
    public const string FramePrefix = "kinect.frames";
    public const string HealthTopic = "kinect.health";

    public static string FrameTopic(int deviceIndex) => $"{FramePrefix}.{deviceIndex}";
}
