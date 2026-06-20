using KinectStream.Capture.Configuration;
using KinectStream.Shared.Models;
using Microsoft.Azure.Kinect.Sensor;
using Microsoft.Extensions.Options;

namespace KinectStream.Capture.Services;

public sealed class KinectDeviceSession : IAsyncDisposable
{
    private readonly int _deviceIndex;
    private readonly CaptureOptions _options;
    private readonly ILogger _logger;
    private Device? _device;
    private string _serialNumber = "unknown";

    public KinectDeviceSession(int deviceIndex, CaptureOptions options, ILogger logger)
    {
        _deviceIndex = deviceIndex;
        _options = options;
        _logger = logger;
    }

    public int DeviceIndex => _deviceIndex;
    public string SerialNumber => _serialNumber;
    public bool IsOpen => _device != null;

    public async Task OpenAsync(CancellationToken cancellationToken)
    {
        if (_deviceIndex > 0)
        {
            _logger.LogInformation("Waiting {DelayMs}ms before opening device {Index} (reduces USB contention)",
                _options.DeviceOpenDelayMs, _deviceIndex);
            await Task.Delay(_options.DeviceOpenDelayMs, cancellationToken);
        }

        var installed = Device.GetInstalledCount();
        if (_deviceIndex >= installed)
        {
            throw new InvalidOperationException(
                $"Device index {_deviceIndex} not found. Only {installed} Kinect(s) detected.");
        }

        _device = Device.Open(_deviceIndex);
        _serialNumber = _device.SerialNum;
        _logger.LogInformation("Opened Kinect {Index}: serial={Serial}", _deviceIndex, _serialNumber);

        var config = new DeviceConfiguration
        {
            ColorFormat = ImageFormat.ColorBGRA32,
            ColorResolution = MapColorResolution(_options.ColorWidth, _options.ColorHeight),
            DepthMode = DepthMode.Off,
            SynchronizedImagesOnly = true,
            CameraFPS = FPS.FPS15,
        };

        _device.StartCameras(config);
        _logger.LogInformation("Cameras started on device {Index} ({Serial})", _deviceIndex, _serialNumber);
    }

    public KinectFrameDto? TryCaptureFrame()
    {
        if (_device is null) return null;

        using var capture = _device.GetCapture(TimeSpan.FromMilliseconds(500));
        if (capture?.Color is null) return null;

        var image = capture.Color;
        var width = image.WidthPixels;
        var height = image.HeightPixels;
        var bgra = GetTightBgra(image);
        var jpeg = FrameEncoder.EncodeJpeg(bgra, width, height, _options.JpegQuality);

        return new KinectFrameDto(
            _deviceIndex,
            _serialNumber,
            DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            jpeg,
            width,
            height);
    }

    public async ValueTask DisposeAsync()
    {
        if (_device is null) return;
        try
        {
            await Task.Run(() =>
            {
                _device.StopCameras();
                _device.Dispose();
            });
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Error closing device {Index}", _deviceIndex);
        }
        finally
        {
            _device = null;
        }
    }

    private static ColorResolution MapColorResolution(int width, int height) =>
        (width, height) switch
        {
            (3840, 2160) => ColorResolution.R2160p,
            (2560, 1440) => ColorResolution.R1440p,
            (1920, 1080) => ColorResolution.R1080p,
            (1280, 720) => ColorResolution.R720p,
            _ => ColorResolution.R720p,
        };

    private static byte[] GetTightBgra(Image image)
    {
        var width = image.WidthPixels;
        var height = image.HeightPixels;
        var stride = image.StrideBytes;
        var buffer = image.Memory;

        if (stride == width * 4)
        {
            return buffer.ToArray();
        }

        var tight = new byte[width * height * 4];
        for (var y = 0; y < height; y++)
        {
            buffer.Span.Slice(y * stride, width * 4).CopyTo(tight.AsSpan(y * width * 4));
        }

        return tight;
    }
}

public sealed class DualKinectCaptureService : BackgroundService
{
    private readonly CaptureOptions _options;
    private readonly KafkaFrameProducer _kafka;
    private readonly ILogger<DualKinectCaptureService> _logger;

    public DualKinectCaptureService(
        IOptions<CaptureOptions> options,
        KafkaFrameProducer kafka,
        ILogger<DualKinectCaptureService> logger)
    {
        _options = options.Value;
        _kafka = kafka;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Dual Kinect capture starting (MockMode={Mock})", _options.UseMockMode);

        if (_options.UseMockMode)
        {
            await RunMockCaptureAsync(stoppingToken);
            return;
        }

        await RunHardwareCaptureAsync(stoppingToken);
    }

    private async Task RunHardwareCaptureAsync(CancellationToken stoppingToken)
    {
        var count = Device.GetInstalledCount();
        _logger.LogInformation("Detected {Count} Azure Kinect device(s)", count);

        if (count == 0)
        {
            _logger.LogError("No Kinect devices found. Set Capture:UseMockMode=true to test without hardware.");
            return;
        }

        var deviceCount = Math.Min(count, _options.MaxDevices);
        var sessions = new List<KinectDeviceSession>();

        for (var i = 0; i < deviceCount; i++)
        {
            var session = new KinectDeviceSession(i, _options, _logger);
            try
            {
                await session.OpenAsync(stoppingToken);
                sessions.Add(session);
                await _kafka.PublishHealthAsync(new DeviceHealthDto(
                    i, session.SerialNumber, "online", null), stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to open Kinect device {Index}", i);
                await _kafka.PublishHealthAsync(new DeviceHealthDto(
                    i, $"device-{i}", "error", ex.Message), stoppingToken);
            }
        }

        if (sessions.Count == 0)
        {
            _logger.LogError("No Kinect sessions could be opened.");
            return;
        }

        var frameInterval = TimeSpan.FromMilliseconds(1000.0 / _options.TargetFps);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var loopStart = DateTime.UtcNow;
                foreach (var session in sessions)
                {
                    try
                    {
                        var frame = session.TryCaptureFrame();
                        if (frame is not null)
                        {
                            await _kafka.PublishFrameAsync(frame, stoppingToken);
                        }
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Capture error on device {Index}", session.DeviceIndex);
                        await _kafka.PublishHealthAsync(new DeviceHealthDto(
                            session.DeviceIndex, session.SerialNumber, "degraded", ex.Message), stoppingToken);
                    }
                }

                var elapsed = DateTime.UtcNow - loopStart;
                var delay = frameInterval - elapsed;
                if (delay > TimeSpan.Zero)
                {
                    await Task.Delay(delay, stoppingToken);
                }
            }
        }
        finally
        {
            foreach (var session in sessions)
            {
                await session.DisposeAsync();
            }
        }
    }

    private async Task RunMockCaptureAsync(CancellationToken stoppingToken)
    {
        var deviceCount = _options.MaxDevices;
        for (var i = 0; i < deviceCount; i++)
        {
            await _kafka.PublishHealthAsync(new DeviceHealthDto(
                i, $"MOCK-{i}", "online", null), stoppingToken);
        }

        var frameNumber = 0L;
        var frameInterval = TimeSpan.FromMilliseconds(1000.0 / _options.TargetFps);

        while (!stoppingToken.IsCancellationRequested)
        {
            for (var i = 0; i < deviceCount; i++)
            {
                var jpeg = FrameEncoder.CreateMockFrame(
                    i, _options.ColorWidth, _options.ColorHeight, _options.JpegQuality, frameNumber);
                var frame = new KinectFrameDto(
                    i, $"MOCK-{i}", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                    jpeg, _options.ColorWidth, _options.ColorHeight);
                await _kafka.PublishFrameAsync(frame, stoppingToken);
            }

            frameNumber++;
            await Task.Delay(frameInterval, stoppingToken);
        }
    }
}
