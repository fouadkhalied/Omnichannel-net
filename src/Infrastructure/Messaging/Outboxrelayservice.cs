using Amazon.SQS;
using Amazon.SQS.Model;
using _netProject.Application.Common.Interfaces;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace _netProject.Infrastructure.Messaging;

// Version 2->3 from the outbox video: reads rows the same transaction guaranteed got written,
// and pushes them onto SQS. If this process dies mid-batch, undispatched rows just get picked
// up again next tick - nothing is lost, and pushing to SQS twice for the same row is harmless
// because the row only flips to DispatchedOnUtc once SendMessageAsync returns successfully.
public class OutboxRelayService : BackgroundService
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(5);
    private const int BatchSize = 20;

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IAmazonSQS _sqs;
    private readonly ILogger<OutboxRelayService> _logger;
    private readonly string _queueUrl;

    public OutboxRelayService(
        IServiceScopeFactory scopeFactory,
        IAmazonSQS sqs,
        IConfiguration configuration,
        ILogger<OutboxRelayService> logger)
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
            await _sqs.SendMessageAsync(new SendMessageRequest
            {
                QueueUrl = _queueUrl,
                MessageBody = message.Payload,
                MessageAttributes = new Dictionary<string, MessageAttributeValue>
                {
                    ["MessageType"] = new MessageAttributeValue { DataType = "String", StringValue = message.Type },
                    ["OutboxMessageId"] = new MessageAttributeValue { DataType = "Number", StringValue = message.Id.ToString() }
                }
            }, ct);

            message.DispatchedOnUtc = DateTimeOffset.UtcNow;
        }

        await context.SaveChangesAsync(ct);

        _logger.LogInformation("Relayed {Count} outbox message(s) to SQS", pending.Count);
    }
}
