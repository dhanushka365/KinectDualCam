namespace KinectStream.Api.Hubs;

public sealed class StreamFrameMessage
{
    public int DeviceIndex { get; init; }
    public string SerialNumber { get; init; } = "";
    public string JpegBase64 { get; init; } = "";
    public int Width { get; init; }
    public int Height { get; init; }
    public long TimestampMs { get; init; }
}

public sealed class StreamHealthMessage
{
    public int DeviceIndex { get; init; }
    public string SerialNumber { get; init; } = "";
    public string Status { get; init; } = "";
    public string? ErrorMessage { get; init; }
}
