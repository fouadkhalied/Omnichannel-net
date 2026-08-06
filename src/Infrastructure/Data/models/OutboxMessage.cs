namespace _netProject.Infrastructure.Data.Models;

public sealed class OutboxMessage
{
    /// <summary>
    /// Primary key.
    /// </summary>
    public Guid Id { get; set; } = Guid.NewGuid();

    /// <summary>
    /// Logical message type (e.g. "TodoListCreated").
    /// Used by the worker to locate the appropriate message handler.
    /// </summary>
    public required string Type { get; set; }

    /// <summary>
    /// Serialized JSON payload.
    /// </summary>
    public required string Payload { get; set; }

    /// <summary>
    /// When the message was created.
    /// </summary>
    public DateTimeOffset OccurredOnUtc { get; set; }

    /// <summary>
    /// Set after the relay successfully publishes the message
    /// to the transport (SQS, RabbitMQ, Kafka, etc.).
    /// </summary>
    public DateTimeOffset? DispatchedOnUtc { get; set; }

    /// <summary>
    /// Set after the worker successfully executes the handler.
    /// Used for idempotency because message brokers are
    /// typically at-least-once delivery.
    /// </summary>
    public DateTimeOffset? CompletedOnUtc { get; set; }

    /// <summary>
    /// Number of processing attempts.
    /// </summary>
    public int RetryCount { get; set; }

    /// <summary>
    /// Last processing error, if any.
    /// </summary>
    public string? Error { get; set; }
}