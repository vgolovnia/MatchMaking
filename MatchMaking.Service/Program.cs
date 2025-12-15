using Confluent.Kafka;
using MatchMaking.Contracts.State;
using MatchMaking.Contracts.State.Interfaces;
using MatchMaking.Service.Background;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

// config
var redisConn = builder.Configuration["Redis:ConnectionString"] ?? "localhost:6379";
var kafkaServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092";

// Redis
builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redisConn));
builder.Services.AddSingleton<IMatchmakingStateStore, RedisMatchmakingStateStore>();

// Kafka producer (request)
builder.Services.AddSingleton<IProducer<Null, string>>(_ =>
{
    var cfg = new ProducerConfig { BootstrapServers = kafkaServers };
    return new ProducerBuilder<Null, string>(cfg).Build();
});

// Background consumer for complete
builder.Services.AddHostedService<MatchCompleteConsumer>();

var app = builder.Build();

app.MapPost("/matchmaking/search", async (string userId,
    IMatchmakingStateStore store,
    IProducer<Null, string> producer,
    IConfiguration cfg) =>
{
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest();

    // If a match already exists for the last successful search - do nothing
    var existing = await store.GetMatchJsonAsync(userId);
    if (existing is not null)
        return Results.NoContent();

    // Rate limit: max 1 request per 100ms
    var rateMs = int.TryParse(cfg["Matchmaking:RateLimitMs"], out var x) ? x : 100;
    var allowed = await store.TryRateLimitAsync(userId, TimeSpan.FromMilliseconds(rateMs));
    if (!allowed)
        return Results.BadRequest();

    // Enqueue and publish request
    await store.EnqueueUserAsync(userId);

    var topic = cfg["Kafka:RequestTopic"] ?? "matchmaking.request";
    await producer.ProduceAsync(topic, new Message<Null, string> { Value = userId });

    return Results.NoContent();
});

app.MapGet("/matchmaking/match", async (string userId, IMatchmakingStateStore store) =>
{
    if (string.IsNullOrWhiteSpace(userId)) return Results.BadRequest();

    var json = await store.GetMatchJsonAsync(userId);
    if (json is null) return Results.NotFound();

    return Results.Text(json, "application/json");
});

app.Run();