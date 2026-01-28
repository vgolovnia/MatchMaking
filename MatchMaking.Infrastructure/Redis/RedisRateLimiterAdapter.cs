using MatchMaking.Application.Ports;
using StackExchange.Redis;

namespace MatchMaking.Infrastructure.Redis;

public sealed class RedisRateLimiterAdapter : IRateLimiter
{
    private readonly IDatabase _db;

    public RedisRateLimiterAdapter(IConnectionMultiplexer mux) => _db = mux.GetDatabase();

    public Task<bool> AllowAsync(string userId, TimeSpan window, CancellationToken ct = default)
        => _db.StringSetAsync(RedisKeys.RateLimit(userId), "1", window, When.NotExists);
}
