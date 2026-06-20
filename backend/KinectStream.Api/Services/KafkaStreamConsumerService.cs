using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using KinectStream.Api.Configuration;
using KinectStream.Api.Hubs;
using KinectStream.Shared;
using KinectStream.Shared.Models;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Options;

namespace KinectStream.Api.Services;

public sealed class KafkaStreamConsumerService : BackgroundService
{
    private readonly IHubContext<StreamHub> _hubContext;
    private readonly KafkaOptions _options;
    private readonly ILogger<KafkaStreamConsumerService> _logger;

    public KafkaStreamConsumerService(
        IHubContext<StreamHub> hubContext,
        IOptions<KafkaOptions> options,
        ILogger<KafkaStreamConsumerService> logger)
    {
        _hubContext = hubContext;
        _options = options.Value;
        _logger = logger;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var topics = Enumerable.Range(0, _options.MaxDevices)
            .Select(KafkaTopics.FrameTopic)
            .Append(KafkaTopics.HealthTopic)
            .ToArray();

        _logger.LogInformation("Subscribing to Kafka topics: {Topics}", string.Join(", ", topics));

        return Task.Run(() => ConsumeLoop(topics, stoppingToken), stoppingToken);
    }

    private void ConsumeLoop(string[] topics, CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = _options.ConsumerGroupId,
            AutoOffsetReset = AutoOffsetReset.Latest,
            EnableAutoCommit = true,
        };

        using var consumer = new ConsumerBuilder<string, byte[]>(config).Build();
        consumer.Subscribe(topics);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(stoppingToken);
                if (result.Message.Value is null) continue;

                if (result.Topic == KafkaTopics.HealthTopic)
                {
                    HandleHealthMessage(result.Message.Value);
                }
                else
                {
                    HandleFrameMessage(result);
                }
            }
            catch (ConsumeException ex)
            {
                _logger.LogError(ex, "Kafka consume error");
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }

        consumer.Close();
    }

    private void HandleFrameMessage(ConsumeResult<string, byte[]> result)
    {
        var headers = result.Message.Headers;
        var deviceIndex = ReadIntHeader(headers, "deviceIndex");
        var serialNumber = ReadStringHeader(headers, "serialNumber") ?? result.Message.Key ?? "unknown";
        var timestampMs = ReadLongHeader(headers, "timestampMs");
        var width = ReadIntHeader(headers, "width");
        var height = ReadIntHeader(headers, "height");

        var message = new StreamFrameMessage
        {
            DeviceIndex = deviceIndex,
            SerialNumber = serialNumber,
            JpegBase64 = Convert.ToBase64String(result.Message.Value),
            Width = width,
            Height = height,
            TimestampMs = timestampMs,
        };

        _ = _hubContext.Clients.All.SendAsync(StreamHub.FrameEvent, message);
    }

    private void HandleHealthMessage(byte[] payload)
    {
        var health = JsonSerializer.Deserialize<DeviceHealthDto>(payload);
        if (health is null) return;

        var message = new StreamHealthMessage
        {
            DeviceIndex = health.DeviceIndex,
            SerialNumber = health.SerialNumber,
            Status = health.Status,
            ErrorMessage = health.ErrorMessage,
        };

        _ = _hubContext.Clients.All.SendAsync(StreamHub.HealthEvent, message);
    }

    private static int ReadIntHeader(Headers headers, string key)
    {
        var data = headers.TryGetLastBytes(key, out var bytes) ? bytes : null;
        return data is { Length: >= 4 } ? BitConverter.ToInt32(data) : 0;
    }

    private static long ReadLongHeader(Headers headers, string key)
    {
        var data = headers.TryGetLastBytes(key, out var bytes) ? bytes : null;
        return data is { Length: >= 8 } ? BitConverter.ToInt64(data) : 0;
    }

    private static string? ReadStringHeader(Headers headers, string key)
    {
        return headers.TryGetLastBytes(key, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;
    }
}
