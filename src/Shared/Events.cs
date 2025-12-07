namespace Shared;

// Raw RabbitMQ Payload
public record DriverLocationUpdate(Guid DriverId, double Latitude, double Longitude, DateTime Timestamp);

// MassTransit Event
public record RideRequestedEvent
{
    public Guid RideId { get; init; }
    public Guid PassengerId { get; init; }
    public string PickupLocation { get; init; } = string.Empty;
    public string DropoffLocation { get; init; } = string.Empty;
}

public static class RabbitConstants
{
    public const string LocationExchange = "telemetry.location.ex";
    public const string LocationQueue = "telemetry.location.q";
    public const string LocationRoutingKey = "driver.update";
}