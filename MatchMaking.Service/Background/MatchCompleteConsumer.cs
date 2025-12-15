using Confluent.Kafka;
using MatchMaking.Contracts.Messages;
using MatchMaking.Contracts.State.Interfaces;
using System.Text.Json;

namespace MatchMaking.Service.Background;

internal sealed class MatchCompleteConsumer : BackgroundService
{
    private readonly IConfiguration _cfg;
    private readonly IMatchmakingStateStore _store;
    private readonly ILogger<MatchCompleteConsumer> _log;

    public MatchCompleteConsumer(
        IConfiguration cfg,
        IMatchmakingStateStore store,
        ILogger<MatchCompleteConsumer> log)
    {
        _cfg = cfg;
        _store = store;
        _log = log;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
        => Task.Run(() => Run(stoppingToken), stoppingToken);

    private void Run(CancellationToken ct)
    {
        var kafkaServers = _cfg["Kafka:BootstrapServers"] ?? "localhost:9092";
        var topic = _cfg["Kafka:CompleteTopic"] ?? "matchmaking.complete";
        var groupId = _cfg["Kafka:CompleteConsumerGroupId"] ?? "matchmaking-service";

        var consumerCfg = new ConsumerConfig
        {
            BootstrapServers = kafkaServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(consumerCfg).Build();
        consumer.Subscribe(topic);

        var ttlSeconds = int.TryParse(_cfg["Matchmaking:MatchTtlSeconds"], out var ttl) ? ttl : 86400;
        var ttlTs = TimeSpan.FromSeconds(ttlSeconds);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                var cr = consumer.Consume(ct);
                if (cr?.Message?.Value is null)
                    continue;

                var msg = JsonSerializer.Deserialize<MatchmakingCompleteMessage>(cr.Message.Value);
                if (msg is null || msg.UserIds.Count == 0)
                    continue;

                _store.SaveMatchForUsersAsync(msg.MatchId, msg.UserIds, ttlTs)
                      .GetAwaiter()
                      .GetResult();

                _log.LogInformation(
                    "Match completed: {MatchId} ({Count} users)",
                    msg.MatchId,
                    msg.UserIds.Count);
            }
            catch (OperationCanceledException)
            {
                // graceful shutdown
            }
            catch (Exception ex)
            {
                _log.LogError(ex, "Error consuming matchmaking.complete");
            }
        }
    }
}
