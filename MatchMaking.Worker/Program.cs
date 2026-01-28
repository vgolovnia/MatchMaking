using Confluent.Kafka;
using MatchMaking.Application.Ports;
using MatchMaking.Application.UseCases;
using MatchMaking.Infrastructure.Kafka;
using MatchMaking.Infrastructure.Redis;
using MatchMaking.Worker;
using StackExchange.Redis;

var builder = Host.CreateApplicationBuilder(args);

var redisConn = builder.Configuration["Redis:ConnectionString"] ?? "localhost:6379";
var kafkaServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092";

// Redis connection
builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redisConn));

// Ports: Redis (queue)
builder.Services.AddSingleton<IMatchQueue, RedisMatchQueueAdapter>();

// Kafka producer (used by KafkaMatchmakingEventsAdapter to publish complete)
builder.Services.AddSingleton<IProducer<Null, string>>(_ =>
{
    var cfg = new ProducerConfig { BootstrapServers = kafkaServers };
    return new ProducerBuilder<Null, string>(cfg).Build();
});

// Ports: Kafka events (request/complete topics)
builder.Services.AddSingleton<IMatchmakingEvents>(sp =>
{
    var producer = sp.GetRequiredService<IProducer<Null, string>>();
    var requestTopic = builder.Configuration["Kafka:RequestTopic"] ?? "matchmaking.request";
    var completeTopic = builder.Configuration["Kafka:CompleteTopic"] ?? "matchmaking.complete";
    return new KafkaMatchmakingEventsAdapter(producer, requestTopic, completeTopic);
});

// Use case
builder.Services.AddTransient<TryMakeMatchUseCase>();

// Hosted service (Kafka consumer for request topic)
builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();
