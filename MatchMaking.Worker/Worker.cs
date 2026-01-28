using Confluent.Kafka;
using MatchMaking.Application.UseCases;

namespace MatchMaking.Worker;

public sealed class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IConfiguration _cfg;
    private readonly TryMakeMatchUseCase _useCase;

    public Worker(
        ILogger<Worker> logger,
        IConfiguration cfg,
        TryMakeMatchUseCase useCase)
    {
        _logger = logger;
        _cfg = cfg;
        _useCase = useCase;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
        => Task.Run(() => Run(stoppingToken), stoppingToken);

    private void Run(CancellationToken ct)
    {
        var kafkaServers = _cfg["Kafka:BootstrapServers"] ?? "localhost:9092";
        var requestTopic = _cfg["Kafka:RequestTopic"] ?? "matchmaking.request";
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

                var made = _useCase.ExecuteAsync(matchSize, ct).GetAwaiter().GetResult();
                if (made)
                {
                    _logger.LogInformation("match making completed");
                }
            }
            catch (OperationCanceledException) { }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Worker error");
            }
        }
    }
}
