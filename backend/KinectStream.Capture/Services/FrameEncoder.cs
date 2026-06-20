using SixLabors.ImageSharp;
using SixLabors.ImageSharp.Formats.Jpeg;
using SixLabors.ImageSharp.PixelFormats;
using SixLabors.ImageSharp.Processing;

namespace KinectStream.Capture.Services;

public static class FrameEncoder
{
    public static byte[] EncodeJpeg(ReadOnlySpan<byte> bgra, int width, int height, int quality)
    {
        using var image = Image.LoadPixelData<Bgra32>(bgra, width, height);
        using var ms = new MemoryStream();
        image.Save(ms, new JpegEncoder { Quality = quality });
        return ms.ToArray();
    }

    public static byte[] CreateMockFrame(int deviceIndex, int width, int height, int quality, long frameNumber)
    {
        using var image = new Image<Rgba32>(width, height);
        var bg = deviceIndex == 0 ? new Rgba32(30, 45, 90) : new Rgba32(90, 45, 20);
        image.Mutate(ctx => ctx.BackgroundColor(bg));

        var barColor = deviceIndex == 0 ? new Rgba32(100, 149, 237) : new Rgba32(255, 99, 71);
        var y = 40 + (int)(frameNumber % Math.Max(1, height - 120));
        for (var x = 20; x < width - 20; x++)
        {
            for (var dy = 0; dy < 8; dy++)
            {
                image[x, y + dy] = barColor;
            }
        }

        using var ms = new MemoryStream();
        image.Save(ms, new JpegEncoder { Quality = quality });
        return ms.ToArray();
    }
}
