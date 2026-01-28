using Confluent.Kafka;
using MatchMaking.Application.Models;
using MatchMaking.Application.Ports;
using System.Text.Json;

namespace MatchMaking.Infrastructure.Kafka;

public sealed class KafkaMatchmakingEventsAdapter : IMatchmakingEvents
{
    private readonly IProducer<Null, string> _producer;
    private readonly string _requestTopic;
    private readonly string _completeTopic;
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public KafkaMatchmakingEventsAdapter(
        IProducer<Null, string> producer,
        string requestTopic,
        string completeTopic)
    {
        _producer = producer;
        _requestTopic = requestTopic;
        _completeTopic = completeTopic;
    }

    public Task PublishSearchRequestedAsync(string userId, CancellationToken ct = default)
        => _producer.ProduceAsync(_requestTopic, new Message<Null, string> { Value = userId }, ct);

    public Task PublishMatchCompletedAsync(MatchResult match, CancellationToken ct = default)
    {
        var json = JsonSerializer.Serialize(match, JsonOptions);
        return _producer.ProduceAsync(_completeTopic, new Message<Null, string> { Value = json }, ct);
    }
}
