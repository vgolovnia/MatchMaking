using Confluent.Kafka;
using MatchMaking.Application.Models;
using MatchMaking.Application.UseCases;
using System.Text.Json;

namespace MatchMaking.Service.Background;

internal sealed class MatchCompleteConsumer : BackgroundService
{
    private readonly IConfiguration _cfg;
    private readonly IServiceProvider _sp;
    private readonly ILogger<MatchCompleteConsumer> _log;

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public MatchCompleteConsumer(IConfiguration cfg, IServiceProvider sp, ILogger<MatchCompleteConsumer> log)
    {
        _cfg = cfg;
        _sp = sp;
        _log = log;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
        => Task.Run(() => Run(stoppingToken), stoppingToken);

    private void Run(CancellationToken ct)
    {
        var kafkaServers = _cfg["Kafka:BootstrapServers"] ?? "localhost:9092";
        var topic = _cfg["Kafka:CompleteTopic"] ?? "matchmaking.complete";
        var groupId = _cfg["Kafka:CompleteConsumerGroupId"] ?? "matchmaking-service";

        var ttlSeconds = int.TryParse(_cfg["Matchmaking:MatchTtlSeconds"], out var ttl) ? ttl : 86400;
        var ttlTs = TimeSpan.FromSeconds(ttlSeconds);

        var consumerCfg = new ConsumerConfig
        {
            BootstrapServers = kafkaServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(consumerCfg).Build();
        consumer.Subscribe(topic);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                var cr = consumer.Consume(ct);
                var payload = cr?.Message?.Value;
                if (string.IsNullOrWhiteSpace(payload))
                    continue;

                var match = JsonSerializer.Deserialize<MatchResult>(payload, JsonOptions);
                if (match is null || string.IsNullOrWhiteSpace(match.MatchId) || match.UserIds.Count == 0)
                    continue;

                using var scope = _sp.CreateScope();
                var useCase = scope.ServiceProvider.GetRequiredService<HandleMatchCompletedUseCase>();

                useCase.ExecuteAsync(match, ttlTs, ct).GetAwaiter().GetResult();

                _log.LogInformation("match making completed: {MatchId} ({Count} users)", match.MatchId, match.UserIds.Count);
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                _log.LogError(ex, "Error consuming matchmaking.complete");
            }
        }
    }
}
