using Confluent.Kafka;
using StackExchange.Redis;
using MatchMaking.Service.Background;
using MatchMaking.Application.Ports;
using MatchMaking.Application.UseCases;
using MatchMaking.Infrastructure.Kafka;
using MatchMaking.Infrastructure.Redis;

var builder = WebApplication.CreateBuilder(args);

// config
var redisConn = builder.Configuration["Redis:ConnectionString"] ?? "localhost:6379";
var kafkaServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092";

// ---- Redis connection ----
builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redisConn));

// ---- Ports: Redis adapters ----
builder.Services.AddSingleton<IRateLimiter, RedisRateLimiterAdapter>();
builder.Services.AddSingleton<IMatchQueue, RedisMatchQueueAdapter>();
builder.Services.AddSingleton<IMatchRepository, RedisMatchRepositoryAdapter>();

// ---- Kafka producer ----
builder.Services.AddSingleton<IProducer<Null, string>>(_ =>
{
    var cfg = new ProducerConfig { BootstrapServers = kafkaServers };
    return new ProducerBuilder<Null, string>(cfg).Build();
});

// ---- Ports: Kafka adapter ----
builder.Services.AddSingleton<IMatchmakingEvents>(sp =>
{
    var producer = sp.GetRequiredService<IProducer<Null, string>>();
    var requestTopic = builder.Configuration["Kafka:RequestTopic"] ?? "matchmaking.request";
    var completeTopic = builder.Configuration["Kafka:CompleteTopic"] ?? "matchmaking.complete";
    return new KafkaMatchmakingEventsAdapter(producer, requestTopic, completeTopic);
});

// ---- Use cases ----
builder.Services.AddTransient<SearchMatchUseCase>();
builder.Services.AddTransient<GetMatchUseCase>();
builder.Services.AddTransient<HandleMatchCompletedUseCase>();

// Background consumer for complete
builder.Services.AddHostedService<MatchCompleteConsumer>();

var app = builder.Build();

app.MapPost("/matchmaking/search", async (
    string userId,
    SearchMatchUseCase useCase,
    IConfiguration cfg,
    CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest();

    var rateMs = int.TryParse(cfg["Matchmaking:RateLimitMs"], out var x) ? x : 100;

    var outcome = await useCase.ExecuteAsync(
        userId,
        TimeSpan.FromMilliseconds(rateMs),
        ct);

    return outcome switch
    {
        SearchMatchOutcome.Accepted => Results.NoContent(), 
        SearchMatchOutcome.RateLimited => Results.BadRequest(),
        _ => Results.BadRequest()
    };
});

app.MapGet("/matchmaking/match", async (
    string userId,
    GetMatchUseCase useCase,
    CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest();

    var match = await useCase.ExecuteAsync(userId, ct);
    if (match is null)
        return Results.NotFound();

    return Results.Json(new { matchId = match.MatchId, userIds = match.UserIds });
});

app.Run();