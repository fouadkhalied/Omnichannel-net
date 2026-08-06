using _netProject.Application.Common.Interfaces;
using _netProject.Infrastructure.Data;
using _netProject.Infrastructure.Data.Interceptors;
using _netProject.Infrastructure.Identity;
using _netProject.Infrastructure.Messaging;
using _netProject.Infrastructure.Messaging.Handlers;
using Microsoft.AspNetCore.Identity;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;

namespace Microsoft.Extensions.DependencyInjection;


public static class DependencyInjection
{
    public static void AddInfrastructureServices(this IHostApplicationBuilder builder)
    {
        // No Secrets Manager anymore - on the VPS this comes from a plain ConnectionStrings__Database
        // env var set in the systemd EnvironmentFile. Locally, Aspire/appsettings.Development.json drive it.
        var connectionString = builder.Configuration.GetConnectionString(Services.Database);
        Guard.Against.Null(connectionString, message: $"Connection string '{Services.Database}' not found.");

        builder.Services.AddScoped<ISaveChangesInterceptor, AuditableEntityInterceptor>();
        builder.Services.AddScoped<ISaveChangesInterceptor, DispatchDomainEventsInterceptor>();

        builder.Services.AddDbContext<ApplicationDbContext>((sp, options) =>
        {
            options.AddInterceptors(sp.GetServices<ISaveChangesInterceptor>());
            options.UseNpgsql(connectionString);
            options.ConfigureWarnings(warnings => warnings.Ignore(RelationalEventId.PendingModelChangesWarning));
        });

        builder.EnrichNpgsqlDbContext<ApplicationDbContext>();

        builder.Services.AddScoped<IApplicationDbContext>(provider => provider.GetRequiredService<ApplicationDbContext>());

        builder.Services.AddScoped<ApplicationDbContextInitialiser>();

        builder.Services.AddAuthentication(options =>
            {
                options.DefaultScheme = IdentityConstants.ApplicationScheme;
                options.DefaultSignInScheme = IdentityConstants.ExternalScheme;
            })
            .AddIdentityCookies();

        builder.Services.AddAuthorizationBuilder();

        builder.Services
            .AddIdentityCore<ApplicationUser>()
            .AddRoles<IdentityRole>()
            .AddEntityFrameworkStores<ApplicationDbContext>()
            .AddSignInManager()
            .AddDefaultTokenProviders()
            .AddApiEndpoints();

        builder.Services.AddSingleton(TimeProvider.System);
        builder.Services.AddTransient<IIdentityService, IdentityService>();

        // Outbox pattern: handlers are resolved by OutboxWorkerService via IOutboxMessageHandler.MessageType.
        // Add one AddScoped line per message type as you introduce new job types.
        builder.Services.AddScoped<IOutboxMessageHandler, TodoListCreatedHandler>();

        // Only run the relay/worker when RabbitMq:HostName is actually configured (i.e. on the VPS,
        // via the systemd env file / docker-compose network). Locally with nothing configured, skip
        // registering them entirely so a missing broker doesn't break local dev/build.
        var rabbitMqHost = builder.Configuration["RabbitMq:HostName"];
        if (!string.IsNullOrWhiteSpace(rabbitMqHost))
        {
            builder.Services.AddSingleton<IConnection>(_ =>
            {
                var factory = new ConnectionFactory
                {
                    HostName = rabbitMqHost,
                    Port = int.TryParse(builder.Configuration["RabbitMq:Port"], out var port) ? port : 5672,
                    UserName = builder.Configuration["RabbitMq:UserName"] ?? "guest",
                    Password = builder.Configuration["RabbitMq:Password"] ?? "guest"
                };

                // RabbitMQ.Client 7.x is async-first; blocking here is fine since this only
                // runs once at startup to hand DI a ready-to-use singleton connection.
                return factory.CreateConnectionAsync().GetAwaiter().GetResult();
            });

            builder.Services.AddHostedService<OutboxRelayService>();
            builder.Services.AddHostedService<OutboxWorkerService>();
        }
    }
}
