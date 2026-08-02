using System.Text.Json;
using Amazon.SecretsManager;
using Amazon.SecretsManager.Model;
using Amazon.SQS;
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

namespace Microsoft.Extensions.DependencyInjection;

public static class DependencyInjection
{
    public static void AddInfrastructureServices(this IHostApplicationBuilder builder)
    {
        // On EC2 (AWS_SECRET_ARN set via systemd env), pull DB creds from Secrets Manager
        // and inject them into configuration before anything below reads the connection string.
        // Locally (no AWS_SECRET_ARN), falls through untouched - Aspire/appsettings.Development.json still drive it.
        ResolveConnectionStringFromSecretsManager(builder);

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

        // Credentials come from the EC2 instance role automatically - nothing to configure here.
        builder.Services.AddSingleton<IAmazonSQS>(_ => new AmazonSQSClient());

        // Outbox pattern: handlers are resolved by OutboxWorkerService via IOutboxMessageHandler.MessageType.
        // Add one AddScoped line per message type as you introduce new job types.
        builder.Services.AddScoped<IOutboxMessageHandler, TodoListCreatedHandler>();

        // Only run the relay/worker when Aws:QueueUrl is actually configured (i.e. on EC2, via the
        // systemd env file). Locally there's no queue to talk to, so skip registering them entirely -
        // otherwise their constructors throw at host startup and break local dev/build.
        if (!string.IsNullOrWhiteSpace(builder.Configuration["Aws:QueueUrl"]))
        {
            builder.Services.AddHostedService<OutboxRelayService>();
            builder.Services.AddHostedService<OutboxWorkerService>();
        }
    }

    private static void ResolveConnectionStringFromSecretsManager(IHostApplicationBuilder builder)
    {
        var secretArn = builder.Configuration["AWS_SECRET_ARN"];
        if (string.IsNullOrWhiteSpace(secretArn))
        {
            return;
        }

        using var client = new AmazonSecretsManagerClient(); // EC2 instance role, no access keys anywhere
        var response = client
            .GetSecretValueAsync(new GetSecretValueRequest { SecretId = secretArn })
            .GetAwaiter()
            .GetResult();

        var secret = JsonSerializer.Deserialize<JsonElement>(response.SecretString);
        var connectionString =
            $"Host={secret.GetProperty("host").GetString()};" +
            $"Port={secret.GetProperty("port").GetInt32()};" +
            $"Database={secret.GetProperty("dbname").GetString()};" +
            $"Username={secret.GetProperty("username").GetString()};" +
            $"Password={secret.GetProperty("password").GetString()}";

        builder.Configuration[$"ConnectionStrings:{Services.Database}"] = connectionString;
    }
}