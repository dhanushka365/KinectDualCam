using System.Text.Json;
using Confluent.Kafka;
using KinectStream.Shared;
using KinectStream.Shared.Models;
using Microsoft.Extensions.Options;
using KinectStream.Capture.Configuration;

namespace KinectStream.Capture.Services;

public sealed class KafkaFrameProducer : IDisposable
{
    private readonly IProducer<string, byte[]> _producer;
    private readonly ILogger<KafkaFrameProducer> _logger;

    public KafkaFrameProducer(IOptions<KafkaOptions> options, ILogger<KafkaFrameProducer> logger)
    {
        _logger = logger;
        var config = new ProducerConfig
        {
            BootstrapServers = options.Value.BootstrapServers,
            Acks = Acks.Leader,
            CompressionType = CompressionType.Snappy,
            MessageMaxBytes = 2_000_000,
        };
        _producer = new ProducerBuilder<string, byte[]>(config).Build();
    }

    public async Task PublishFrameAsync(KinectFrameDto frame, CancellationToken cancellationToken)
    {
        var topic = KafkaTopics.FrameTopic(frame.DeviceIndex);
        var headers = new Headers
        {
            { "deviceIndex", BitConverter.GetBytes(frame.DeviceIndex) },
            { "serialNumber", System.Text.Encoding.UTF8.GetBytes(frame.SerialNumber) },
            { "timestampMs", BitConverter.GetBytes(frame.TimestampMs) },
            { "width", BitConverter.GetBytes(frame.Width) },
            { "height", BitConverter.GetBytes(frame.Height) },
        };

        try
        {
            await _producer.ProduceAsync(topic, new Message<string, byte[]>
            {
                Key = frame.SerialNumber,
                Value = frame.JpegData,
                Headers = headers,
            }, cancellationToken);
        }
        catch (ProduceException<string, byte[]> ex)
        {
            _logger.LogError(ex, "Failed to publish frame for device {DeviceIndex}", frame.DeviceIndex);
        }
    }

    public async Task PublishHealthAsync(DeviceHealthDto health, CancellationToken cancellationToken)
    {
        var payload = JsonSerializer.SerializeToUtf8Bytes(health);
        try
        {
            await _producer.ProduceAsync(KafkaTopics.HealthTopic, new Message<string, byte[]>
            {
                Key = health.SerialNumber,
                Value = payload,
            }, cancellationToken);
        }
        catch (ProduceException<string, byte[]> ex)
        {
            _logger.LogError(ex, "Failed to publish health for device {DeviceIndex}", health.DeviceIndex);
        }
    }

    public void Dispose() => _producer.Dispose();
}
