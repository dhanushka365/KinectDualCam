namespace KinectStream.Shared.Models;

public sealed record KinectFrameDto(
    int DeviceIndex,
    string SerialNumber,
    long TimestampMs,
    byte[] JpegData,
    int Width,
    int Height);

public sealed record DeviceHealthDto(
    int DeviceIndex,
    string SerialNumber,
    string Status,
    string? ErrorMessage);
