using Confluent.Kafka;
using MatchMaking.Contracts.State;
using MatchMaking.Contracts.State.Interfaces;
using MatchMaking.Worker;
using StackExchange.Redis;

var builder = Host.CreateApplicationBuilder(args);

var redisConn = builder.Configuration["Redis:ConnectionString"] ?? "localhost:6379";
var kafkaServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092";

// Redis
builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redisConn));
builder.Services.AddSingleton<IMatchmakingStateStore, RedisMatchmakingStateStore>();

// Kafka producer (complete)
builder.Services.AddSingleton<IProducer<Null, string>>(_ =>
{
    var cfg = new ProducerConfig { BootstrapServers = kafkaServers };
    return new ProducerBuilder<Null, string>(cfg).Build();
});

builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();
