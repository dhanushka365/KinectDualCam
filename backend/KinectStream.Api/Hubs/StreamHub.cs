using Microsoft.AspNetCore.SignalR;

namespace KinectStream.Api.Hubs;

public sealed class StreamHub : Hub
{
    public const string FrameEvent = "FrameReceived";
    public const string HealthEvent = "HealthUpdated";
}
