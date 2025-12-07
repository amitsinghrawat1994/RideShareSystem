using BookingWorker.Consumers;
using MassTransit;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddMassTransit(x =>
{
    x.AddConsumer<RideRequestConsumer>();

    x.UsingRabbitMq((context, cfg) =>
    {
        cfg.Host(builder.Configuration["RabbitMQ:Host"], "/", h =>
        {
            h.Username(builder.Configuration["RabbitMQ:User"]);
            h.Password(builder.Configuration["RabbitMQ:Pass"]);
        });

        // Expert Configuration: Retry & Topology
        cfg.ReceiveEndpoint("ride-booking-service", e =>
        {
            // 1. Resilience: Retry 3 times, waiting 2s, 5s, 10s
            e.UseMessageRetry(r => r.Intervals(2000, 5000, 10000));

            // 2. Concurrency Limit (Don't overwhelm the DB)
            e.PrefetchCount = 10;

            // 3. Connect the Consumer
            e.ConfigureConsumer<RideRequestConsumer>(context);
        });
    });
});

var host = builder.Build();
host.Run();