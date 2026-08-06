using _netProject.Application.Common.Interfaces;
using Microsoft.Extensions.Logging;

namespace _netProject.Infrastructure.Messaging.Handlers;

// Stand-in for a real side effect (send an email, call a webhook, etc.).
// Swap the body out once you've picked a provider - the plumbing around it
// (relay, worker, idempotency, DLQ) doesn't change.
public class TodoListCreatedHandler : IOutboxMessageHandler
{
    private readonly ILogger<TodoListCreatedHandler> _logger;

    public TodoListCreatedHandler(ILogger<TodoListCreatedHandler> logger)
    {
        _logger = logger;
    }

    public string MessageType => "TodoListCreatedEvent";

    public Task HandleAsync(string payload, CancellationToken cancellationToken)
    {
        _logger.LogInformation("Handling TodoListCreated outbox message: {Payload}", payload);
        return Task.CompletedTask;
    }
}
