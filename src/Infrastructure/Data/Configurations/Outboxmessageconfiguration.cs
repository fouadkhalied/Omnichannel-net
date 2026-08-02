using _netProject.Domain.Entities;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace _netProject.Infrastructure.Data.Configurations;

public class OutboxMessageConfiguration : IEntityTypeConfiguration<OutboxMessage>
{
    public void Configure(EntityTypeBuilder<OutboxMessage> builder)
    {
        builder.Property(o => o.Type)
            .HasMaxLength(200)
            .IsRequired();

        builder.Property(o => o.Payload)
            .IsRequired();

        // The relay polls WHERE DispatchedOnUtc IS NULL - keep that fast as the table grows.
        builder.HasIndex(o => o.DispatchedOnUtc);
    }
}
