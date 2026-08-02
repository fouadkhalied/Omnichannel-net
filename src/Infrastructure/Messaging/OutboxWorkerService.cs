using Amazon.SQS;
using Amazon.SQS.Model;
using _netProject.Application.Common.Interfaces;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace _netProject.Infrastructure.Messaging;

// Version 3->4 from the outbox video: consumes the queue, is idempotent against
// at-least-once delivery, and lets SQS's own redrive policy (maxReceiveCount: 5,
// configured on the queue in CDK) move poison messages to the DLQ - this class
// never deletes a message it failed to process, it just leaves it for the
// visibility timeout to expire and another attempt to pick it up.
public class OutboxWorkerService : BackgroundService
{
    private const int MaxMessagesPerPoll = 10;
    private const int LongPollSeconds = 20;

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IAmazonSQS _sqs;
    private readonly ILogger<OutboxWorkerService> _logger;
    private readonly string _queueUrl;

    public OutboxWorkerService(
        IServiceScopeFactory scopeFactory,
        IAmazonSQS sqs,
        IConfiguration configuration,
        ILogger<OutboxWorkerService> logger)
    {
        _scopeFactory = scopeFactory;
        _sqs = sqs;
        _logger = logger;
        _queueUrl = configuration["Aws:QueueUrl"]
            ?? throw new InvalidOperationException("Configuration key 'Aws:QueueUrl' is missing.");
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            ReceiveMessageResponse response;
            try
            {
                response = await _sqs.ReceiveMessageAsync(new ReceiveMessageRequest
                {
                    QueueUrl = _queueUrl,
                    MaxNumberOfMessages = MaxMessagesPerPoll,
                    WaitTimeSeconds = LongPollSeconds,
                    MessageAttributeNames = new List<string> { "All" }
                }, stoppingToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogError(ex, "Failed to poll SQS; backing off");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
                continue;
            }

            foreach (var message in response.Messages)
            {
                await ProcessMessageAsync(message, stoppingToken);
            }
        }
    }

    private async Task ProcessMessageAsync(Message message, CancellationToken ct)
    {
        using var scope = _scopeFactory.CreateScope();
        var context = scope.ServiceProvider.GetRequiredService<IApplicationDbContext>();
        var handlers = scope.ServiceProvider.GetServices<IOutboxMessageHandler>();

        if (!message.MessageAttributes.TryGetValue("OutboxMessageId", out var idAttribute) ||
            !int.TryParse(idAttribute.StringValue, out var outboxMessageId))
        {
            _logger.LogWarning("SQS message {ReceiptHandle} has no valid OutboxMessageId attribute; discarding.", message.ReceiptHandle);
            await DeleteAsync(message, ct);
            return;
        }

        var outboxMessage = await context.OutboxMessages.FindAsync(new object[] { outboxMessageId }, ct);
        if (outboxMessage is null)
        {
            _logger.LogWarning("Outbox message {Id} referenced by SQS no longer exists; discarding.", outboxMessageId);
            await DeleteAsync(message, ct);
            return;
        }

        // Idempotency check: SQS is at-least-once, so this message may already have been
        // processed by a previous delivery. If so, this is a harmless duplicate - drop it.
        if (outboxMessage.CompletedOnUtc is not null)
        {
            _logger.LogInformation("Outbox message {Id} already completed; skipping duplicate delivery.", outboxMessageId);
            await DeleteAsync(message, ct);
            return;
        }

        var handler = handlers.FirstOrDefault(h => h.MessageType == outboxMessage.Type);
        if (handler is null)
        {
            // No handler will ever exist for this until you add one - retrying won't help,
            // so log loudly (this should page someone) and drop rather than looping forever.
            _logger.LogError("No IOutboxMessageHandler registered for message type '{Type}'.", outboxMessage.Type);
            await DeleteAsync(message, ct);
            return;
        }

        try
        {
            await handler.HandleAsync(outboxMessage.Payload, ct);

            outboxMessage.CompletedOnUtc = DateTimeOffset.UtcNow;
            await context.SaveChangesAsync(ct);

            await DeleteAsync(message, ct);
        }
        catch (Exception ex)
        {
            outboxMessage.RetryCount++;
            outboxMessage.Error = ex.Message;
            await context.SaveChangesAsync(ct);

            _logger.LogError(ex, "Outbox message {Id} failed (attempt {Attempt})", outboxMessageId, outboxMessage.RetryCount);

            // Deliberately not deleting: the message stays in-flight until the visibility
            // timeout (30s, set in CDK) expires, then SQS redelivers it. After 5 failed
            // receives total, SQS's redrive policy moves it to the DLQ automatically.
        }
    }

    private Task DeleteAsync(Message message, CancellationToken ct) =>
        _sqs.DeleteMessageAsync(new DeleteMessageRequest
        {
            QueueUrl = _queueUrl,
            ReceiptHandle = message.ReceiptHandle
        }, ct);
}
