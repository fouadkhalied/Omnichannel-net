using System.Text;
using _netProject.Application.Common.Interfaces;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace _netProject.Infrastructure.Messaging;

// Version 2->3 from the outbox video: reads rows the same transaction guaranteed got written,
// and publishes them to RabbitMQ. If this process dies mid-batch, undispatched rows just get
// picked up again next tick - nothing is lost, and publishing twice for the same row is harmless
// because the row only flips to DispatchedOnUtc once BasicPublishAsync returns successfully.
public class OutboxRelayService : BackgroundService
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(5);
    private const int BatchSize = 20;

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConnection _connection;
    private readonly ILogger<OutboxRelayService> _logger;
    private readonly string _queueName;
    private IChannel? _channel;

    public OutboxRelayService(
        IServiceScopeFactory scopeFactory,
        IConnection connection,
        IConfiguration configuration,
        ILogger<OutboxRelayService> logger)
    {
        _scopeFactory = scopeFactory;
        _connection = connection;
        _logger = logger;
        _queueName = configuration["RabbitMq:QueueName"] ?? "outbox-messages";
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _channel = await _connection.CreateChannelAsync(cancellationToken: stoppingToken);
        await _channel.QueueDeclareAsync(_queueName, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await RelayPendingMessagesAsync(stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Outbox relay iteration failed");
            }

            await Task.Delay(PollInterval, stoppingToken);
        }
    }

    private async Task RelayPendingMessagesAsync(CancellationToken ct)
    {
        using var scope = _scopeFactory.CreateScope();
        var context = scope.ServiceProvider.GetRequiredService<IApplicationDbContext>();

        var pending = await context.OutboxMessages
            .Where(m => m.DispatchedOnUtc == null)
            .OrderBy(m => m.OccurredOnUtc)
            .Take(BatchSize)
            .ToListAsync(ct);

        if (pending.Count == 0)
        {
            return;
        }

        foreach (var message in pending)
        {
            var props = new BasicProperties
            {
                Persistent = true,
                Headers = new Dictionary<string, object?>
                {
                    ["MessageType"] = message.Type,
                    ["OutboxMessageId"] = message.Id,
                    ["RetryCount"] = 0
                }
            };

            await _channel!.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: _queueName,
                mandatory: false,
                basicProperties: props,
                body: Encoding.UTF8.GetBytes(message.Payload),
                cancellationToken: ct);

            message.DispatchedOnUtc = DateTimeOffset.UtcNow;
        }

        await context.SaveChangesAsync(ct);

        _logger.LogInformation("Relayed {Count} outbox message(s) to RabbitMQ", pending.Count);
    }
}
