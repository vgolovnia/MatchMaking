using MatchMaking.Application.Models;
using MatchMaking.Application.Ports;
using StackExchange.Redis;
using System.Text.Json;

namespace MatchMaking.Infrastructure.Redis;

public sealed class RedisMatchRepositoryAdapter : IMatchRepository
{
    private readonly IDatabase _db;
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public RedisMatchRepositoryAdapter(IConnectionMultiplexer mux) => _db = mux.GetDatabase();

    public async Task<MatchResult?> GetByUserAsync(string userId, CancellationToken ct = default)
    {
        var v = await _db.StringGetAsync(RedisKeys.MatchByUser(userId));
        if (!v.HasValue) return null;

        return JsonSerializer.Deserialize<MatchResult>(v.ToString(), JsonOptions);
    }

    public async Task SaveForUsersAsync(MatchResult match, TimeSpan ttl, CancellationToken ct = default)
    {
        var payload = JsonSerializer.Serialize(match, JsonOptions);

        var tasks = new List<Task>(match.UserIds.Count);
        foreach (var u in match.UserIds)
            tasks.Add(_db.StringSetAsync(RedisKeys.MatchByUser(u), payload, ttl));

        await Task.WhenAll(tasks);
    }
}
