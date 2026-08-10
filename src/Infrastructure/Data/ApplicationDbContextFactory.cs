using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace _netProject.Infrastructure.Data;

// Used only by `dotnet ef` design-time tooling (migrations add/update/script).
// Aspire injects the real connection string at runtime via service discovery,
// which isn't available to design-time tools - this gives EF a fallback so
// `dotnet ef migrations add` works without a live Aspire session running.
public class ApplicationDbContextFactory : IDesignTimeDbContextFactory<ApplicationDbContext>
{
    public ApplicationDbContext CreateDbContext(string[] args)
    {
        var optionsBuilder = new DbContextOptionsBuilder<ApplicationDbContext>();

        // Design-time only - never used at runtime, never actually connected to.
        // EF just needs a syntactically valid connection string to build the model.
        optionsBuilder.UseNpgsql("Host=localhost;Database=design_time_only;Username=postgres;Password=postgres");

        return new ApplicationDbContext(optionsBuilder.Options);
    }
}