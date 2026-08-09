namespace _netProject.Infrastructure.Messaging;

/// <summary>
/// Handles a single outbox message type. Implementations are resolved by
/// OutboxWorkerService, matching MessageType against the value stored on
/// the OutboxMessage row (and echoed back in the RabbitMQ header).
/// </summary>
public interface IOutboxMessageHandler
{
    /// <summary>
    /// The OutboxMessage.Type this handler processes, e.g. "TodoListCreatedEvent".
    /// </summary>
    string MessageType { get; }

    Task HandleAsync(string payload, CancellationToken cancellationToken);
}