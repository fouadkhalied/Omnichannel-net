namespace _netProject.Application.Common.Interfaces;

// Implement one of these per OutboxMessage.Type, register it in Infrastructure's DI,
// and OutboxWorkerService will dispatch to it automatically by matching MessageType.
public interface IOutboxMessageHandler
{
    string MessageType { get; }

    Task HandleAsync(string payload, CancellationToken cancellationToken);
}
