namespace _netProject.Domain.Entities;

// The transactional outbox row. Written in the SAME SaveChangesAsync call as whatever
// domain change triggered it (see CreateTodoListCommandHandler for an example), so either
// both the domain change and this row are committed, or neither is - no lost jobs.
public class OutboxMessage : BaseEntity
{
    // Identifies which IOutboxMessageHandler processes this message (e.g. "TodoListCreated").
    public required string Type { get; set; }

    // JSON payload the handler deserializes.
    public required string Payload { get; set; }

    public DateTimeOffset OccurredOnUtc { get; set; }

    // Set by OutboxRelayService once the message has been pushed to SQS.
    public DateTimeOffset? DispatchedOnUtc { get; set; }

    // Set by OutboxWorkerService once the handler has run successfully.
    // Checked by the worker for idempotency - SQS is at-least-once delivery,
    // so a message can be delivered twice; this field is what makes a re-delivery a no-op.
    public DateTimeOffset? CompletedOnUtc { get; set; }

    public int RetryCount { get; set; }

    public string? Error { get; set; }
}
