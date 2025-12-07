
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared;

public class LocationIngestor : BackgroundService
{
    private readonly IConnection _connection;
    private IChannel _channel;
    private readonly ILogger<LocationIngestor> _logger;
    public LocationIngestor(IConfiguration config, ILogger<LocationIngestor> logger)
    {
        _logger = logger;

        var factory = new ConnectionFactory
        {
            HostName = config["RabbitMQ:Host"],
            UserName = config["RabbitMQ:User"],
            Password = config["RabbitMQ:Pass"],
            // DispatchConsumersAsync = true
        };

        _connection = factory.CreateConnectionAsync().GetAwaiter().GetResult();
    }

    public override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _channel = await _connection.CreateChannelAsync();

        // 1. Declare Topology
        await _channel.ExchangeDeclareAsync(RabbitConstants.LocationExchange, ExchangeType.Direct, durable: true);
        await _channel.QueueDeclareAsync(RabbitConstants.LocationQueue, durable: true, exclusive: false, autoDelete: false);
        await _channel.QueueBindAsync(RabbitConstants.LocationQueue, RabbitConstants.LocationExchange, RabbitConstants.LocationRoutingKey);

        //2. High throughput QoS
        await _channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 50, global: false);

        var consumer = new AsyncEventingBasicConsumer(_channel);

        consumer.ReceivedAsync += async (model, ea) =>
        {
            try
            {
                var body = ea.Body.ToArray();
                var msg = JsonSerializer.Deserialize<DriverLocationUpdate>(Encoding.UTF8.GetString(body));

                // Simulate fast DB write
                _logger.LogInformation($"[Raw-Sub] Updating Map: {msg.DriverId} @ {msg.Latitude},{msg.Longitude}");

                // ack multiple if needed but here we ack individual
                await _channel.BasicAckAsync(ea.DeliveryTag, false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing location");

                // for telemetry, we might just nack and discard (requeue: false)
                await _channel.BasicNackAsync(ea.DeliveryTag, false, false);
            }
        };

        await _channel.BasicConsumeAsync(RabbitConstants.LocationQueue, autoAck: false, consumer: consumer);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

}