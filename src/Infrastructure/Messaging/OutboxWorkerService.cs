using System.Text;
using _netProject.Infrastructure.Data;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace _netProject.Infrastructure.Messaging;

// Version 3->4 from the outbox video: consumes the queue, is idempotent against at-least-once
// delivery, and dead-letters after 5 attempts. RabbitMQ has no built-in "maxReceiveCount" like
// SQS, so retry counting is done by hand here: on failure, ack the original delivery (we're
// taking over redelivery bookkeeping ourselves) and republish with an incremented RetryCount
// header - back onto the main queue if under the limit, onto the DLQ once it's exceeded.
public class OutboxWorkerService : BackgroundService
{
    private const int MaxAttempts = 5;

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConnection _connection;
    private readonly ILogger<OutboxWorkerService> _logger;
    private readonly string _queueName;
    private readonly string _deadLetterQueueName;
    private IChannel? _channel;

    public OutboxWorkerService(
        IServiceScopeFactory scopeFactory,
        IConnection connection,
        IConfiguration configuration,
        ILogger<OutboxWorkerService> logger)
    {
        _scopeFactory = scopeFactory;
        _connection = connection;
        _logger = logger;
        _queueName = configuration["RabbitMq:QueueName"] ?? "outbox-messages";
        _deadLetterQueueName = configuration["RabbitMq:DeadLetterQueueName"] ?? "outbox-messages-dlq";
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _channel = await _connection.CreateChannelAsync(cancellationToken: stoppingToken);
        await _channel.QueueDeclareAsync(_queueName, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
        await _channel.QueueDeclareAsync(_deadLetterQueueName, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += async (_, ea) => await ProcessMessageAsync(ea, stoppingToken);

        await _channel.BasicConsumeAsync(_queueName, autoAck: false, consumer: consumer, cancellationToken: stoppingToken);

        // The consumer callback above does the actual work; just keep the service alive
        // until shutdown is requested.
        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
        catch (OperationCanceledException)
        {
            // Expected on shutdown.
        }
    }

    private async Task ProcessMessageAsync(BasicDeliverEventArgs ea, CancellationToken ct)
    {
        using var scope = _scopeFactory.CreateScope();
        var context = scope.ServiceProvider.GetRequiredService<ApplicationDbContext>();
        var handlers = scope.ServiceProvider.GetServices<IOutboxMessageHandler>();

        var headers = ea.BasicProperties.Headers;
        if (headers is null || !TryReadHeaderString(headers, "OutboxMessageId", out var idText) ||
            !Guid.TryParse(idText, out var outboxMessageId))
        {
            _logger.LogWarning("RabbitMQ message missing a valid OutboxMessageId header; discarding.");
            await _channel!.BasicAckAsync(ea.DeliveryTag, false, ct);
            return;
        }

        var retryCount = headers.TryGetValue("RetryCount", out var rc) && rc is int rcInt ? rcInt : 0;

        var outboxMessage = await context.OutboxMessages.FindAsync(new object[] { outboxMessageId }, ct);
        if (outboxMessage is null)
        {
            _logger.LogWarning("Outbox message {Id} referenced by RabbitMQ no longer exists; discarding.", outboxMessageId);
            await _channel!.BasicAckAsync(ea.DeliveryTag, false, ct);
            return;
        }

        // Idempotency check: at-least-once delivery means this message may already have been
        // processed by an earlier delivery. If so, this is a harmless duplicate - drop it.
        if (outboxMessage.CompletedOnUtc is not null)
        {
            _logger.LogInformation("Outbox message {Id} already completed; skipping duplicate delivery.", outboxMessageId);
            await _channel!.BasicAckAsync(ea.DeliveryTag, false, ct);
            return;
        }

        var messageType = TryReadHeaderString(headers, "MessageType", out var mt) ? mt : outboxMessage.Type;
        var handler = handlers.FirstOrDefault(h => h.MessageType == messageType);
        if (handler is null)
        {
            // No handler will ever exist for this until you add one - retrying won't help,
            // so log loudly (this should page someone) and drop rather than looping forever.
            _logger.LogError("No IOutboxMessageHandler registered for message type '{Type}'.", messageType);
            await _channel!.BasicAckAsync(ea.DeliveryTag, false, ct);
            return;
        }

        try
        {
            await handler.HandleAsync(outboxMessage.Payload, ct);

            outboxMessage.CompletedOnUtc = DateTimeOffset.UtcNow;
            await context.SaveChangesAsync(ct);

            await _channel!.BasicAckAsync(ea.DeliveryTag, false, ct);
        }
        catch (Exception ex)
        {
            outboxMessage.RetryCount = retryCount + 1;
            outboxMessage.Error = ex.Message;
            await context.SaveChangesAsync(ct);

            _logger.LogError(ex, "Outbox message {Id} failed (attempt {Attempt})", outboxMessageId, outboxMessage.RetryCount);

            // Ack the original delivery regardless - retry bookkeeping is handled via the
            // RetryCount header on a republished copy, not RabbitMQ's native requeue.
            await _channel!.BasicAckAsync(ea.DeliveryTag, false, ct);

            if (outboxMessage.RetryCount >= MaxAttempts)
            {
                await PublishAsync(_deadLetterQueueName, outboxMessage.Id, outboxMessage.Type, outboxMessage.Payload, outboxMessage.RetryCount, ct);
                _logger.LogError("Outbox message {Id} exceeded {Max} attempts; moved to DLQ.", outboxMessageId, MaxAttempts);
            }
            else
            {
                await PublishAsync(_queueName, outboxMessage.Id, outboxMessage.Type, outboxMessage.Payload, outboxMessage.RetryCount, ct);
            }
        }
    }

    private async Task PublishAsync(string queueName, Guid outboxMessageId, string type, string payload, int retryCount, CancellationToken ct)
    {
        var props = new BasicProperties
        {
            Persistent = true,
            Headers = new Dictionary<string, object?>
            {
                ["MessageType"] = type,
                ["OutboxMessageId"] = outboxMessageId.ToString(),
                ["RetryCount"] = retryCount
            }
        };

        await _channel!.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: queueName,
            mandatory: false,
            basicProperties: props,
            body: Encoding.UTF8.GetBytes(payload),
            cancellationToken: ct);
    }

    // RabbitMQ.Client decodes AMQP long-strings back as byte[] on receipt, not string - only
    // values you never round-tripped through the wire (or explicitly typed) come back as
    // string. This handles either shape so header reads don't silently misparse.
    private static bool TryReadHeaderString(IDictionary<string, object?> headers, string key, out string? value)
    {
        if (!headers.TryGetValue(key, out var raw) || raw is null)
        {
            value = null;
            return false;
        }

        value = raw switch
        {
            byte[] bytes => Encoding.UTF8.GetString(bytes),
            string s => s,
            _ => raw.ToString()
        };

        return !string.IsNullOrEmpty(value);
    }
}