using Confluent.Kafka;
using MatchMaking.Contracts.Messages;
using MatchMaking.Contracts.State.Interfaces;
using System.Text.Json;

namespace MatchMaking.Worker;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IConfiguration _cfg;
    private readonly IMatchmakingStateStore _store;
    private readonly IProducer<Null, string> _producer;

    public Worker(
        ILogger<Worker> logger,
        IConfiguration cfg,
        IMatchmakingStateStore store,
        IProducer<Null, string> producer)
    {
        _logger = logger;
        _cfg = cfg;
        _store = store;
        _producer = producer;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
        => Task.Run(() => Run(stoppingToken), stoppingToken);

    private void Run(CancellationToken ct)
    {
        var kafkaServers = _cfg["Kafka:BootstrapServers"] ?? "localhost:9092";
        var requestTopic = _cfg["Kafka:RequestTopic"] ?? "matchmaking.request";
        var completeTopic = _cfg["Kafka:CompleteTopic"] ?? "matchmaking.complete";
        var groupId = _cfg["Kafka:RequestConsumerGroupId"] ?? "matchmaking-workers";

        var matchSize = int.TryParse(_cfg["Matchmaking:MatchSize"], out var ms) ? ms : 3;
        if (matchSize <= 0) matchSize = 3;

        var consumerCfg = new ConsumerConfig
        {
            BootstrapServers = kafkaServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(consumerCfg).Build();
        consumer.Subscribe(requestTopic);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                var cr = consumer.Consume(ct);
                if (cr?.Message?.Value is null) continue;

                var users = _store.TryPopUsersAsync(matchSize).GetAwaiter().GetResult();
                if (users.Count != matchSize) continue;

                var matchId = Guid.NewGuid().ToString();
                var msg = new MatchmakingCompleteMessage(matchId, users);
                var json = JsonSerializer.Serialize(msg);

                _producer.Produce(completeTopic, new Message<Null, string> { Value = json });
                _producer.Flush(TimeSpan.FromSeconds(5));

                _logger.LogInformation("match making completed: {MatchId} ({Count} users)", matchId, users.Count);
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Worker error");
            }
        }
    }
}
