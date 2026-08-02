using System.Text.Json;
using _netProject.Application.Common.Interfaces;
using _netProject.Domain.Entities;
using _netProject.Domain.ValueObjects;

namespace _netProject.Application.TodoLists.Commands.CreateTodoList;

public record CreateTodoListCommand : IRequest<int>
{
    public string? Title { get; init; }

    public string? Colour { get; init; }
}

public class CreateTodoListCommandHandler : IRequestHandler<CreateTodoListCommand, int>
{
    private readonly IApplicationDbContext _context;

    public CreateTodoListCommandHandler(IApplicationDbContext context)
    {
        _context = context;
    }

    public async Task<int> Handle(CreateTodoListCommand request, CancellationToken cancellationToken)
    {
        var entity = new TodoList
        {
            Title = request.Title,
            Colour = Colour.From(request.Colour ?? Colour.Grey)
        };

        _context.TodoLists.Add(entity);

        // Demo of the outbox pattern: this row is written in the SAME SaveChangesAsync
        // call as the TodoList insert below, so both commit or neither does.
        // OutboxRelayService picks it up and pushes it to SQS; OutboxWorkerService
        // consumes it and runs TodoListCreatedHandler.
        _context.OutboxMessages.Add(new OutboxMessage
        {
            Type = "TodoListCreated",
            Payload = JsonSerializer.Serialize(new { entity.Title }),
            OccurredOnUtc = DateTimeOffset.UtcNow
        });

        await _context.SaveChangesAsync(cancellationToken);

        return entity.Id;
    }
}
