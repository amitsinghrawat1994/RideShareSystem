using MassTransit;
using Shared;

namespace BookingWorker.Consumers;

public class RideRequestConsumer : IConsumer<RideRequestedEvent>
{
    private readonly ILogger<RideRequestConsumer> _logger;

    public RideRequestConsumer(ILogger<RideRequestConsumer> logger)
    {
        _logger = logger;
    }

    public async Task Consume(ConsumeContext<RideRequestedEvent> context)
    {
        var ride = context.Message;
        _logger.LogInformation($"[MT-Export] Processing Ride {ride.RideId} for {ride.PassengerId}");

        try
        {
            // Simulate Business Logic Validation
            if (string.IsNullOrEmpty(ride.PickupLocation))
            {
                // Throwing here will trigger MassTransit's retry policy
                // If it fails all retries, it moves to "ride_requested_event_error" queue automatically
                throw new ArgumentException("Pickup location required");
            }

            // Simulate DB Transaction
            await Task.Delay(100);

            _logger.LogInformation($"[MT-Expert] Ride {ride.RideId} Booked Successfully.");
        }
        catch (Exception ex)
        {
            _logger.LogError($"[MT-Expert] Failed to book ride: {ex.Message}");
            throw; // Must rethrow for MassTransit to handle the Retry/Move to DLQ
        }
    }
}