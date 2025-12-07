using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using Shared;

namespace TelemetryAPI.Services;

public class RawRabbitPublisher : IDisposable
{
    private readonly IConnection _connection;
    private readonly ILogger<RawRabbitPublisher> _logger;
    private readonly ConnectionFactory _factory;

    public RawRabbitPublisher(IConfiguration config, ILogger<RawRabbitPublisher> logger)
    {
        _logger = logger;
        _factory = new ConnectionFactory
        {
            HostName = config["RabbitMQ:HostName"],
            UserName = config["RabbitMQ:UserName"],
            Password = config["RabbitMQ:Password"]
        };

        _connection = _factory.CreateConnectionAsync().GetAwaiter().GetResult();

    }


    public async Task PublishLocationAsync(DriverLocationUpdate location)
    {
        // 1. Create Channel (Lightweight, but not thread-safe, so we create per request or use a pool)
        using var channel = await _connection.CreateChannelAsync();

        // 2. Declare Exchange (Idempotent - ensures it exists)
        await channel.ExchangeDeclareAsync(
            exchange: RabbitConstants.LocationExchange,
            type: ExchangeType.Direct,
            durable: true);

        // 3. Serialize
        var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(location));

        // 4. Publish (Basic Properties for minimal overhead)
        var props = new BasicProperties { ContentType = "application/json", DeliveryMode = DeliveryModes.Transient }; // Transient = faster, less reliable

        await channel.BasicPublishAsync(
            exchange: RabbitConstants.LocationExchange,
            routingKey: RabbitConstants.LocationRoutingKey,
            mandatory: false,
            basicProperties: props,
            body: body);
        _logger.LogInformation($"[Raw] Location sent for Driver {location.DriverId}");
    }

    public void Dispose()
    {
        _connection?.CloseAsync().Wait();
        _connection?.Dispose();
    }
}