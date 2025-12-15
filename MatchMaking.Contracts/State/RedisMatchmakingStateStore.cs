using MatchMaking.Contracts.Http;
using MatchMaking.Contracts.State.Interfaces;
using StackExchange.Redis;
using System.Text.Json;

namespace MatchMaking.Contracts.State;

public sealed class RedisMatchmakingStateStore : IMatchmakingStateStore
{
    private readonly IDatabase _db;

    private const string EnqueueScript = @"
local added = redis.call('SADD', KEYS[1], ARGV[1])
if added == 1 then
  redis.call('LPUSH', KEYS[2], ARGV[1])
  return 1
end
return 0
";

    private const string PopNScript = @"
local n = tonumber(ARGV[1])
local len = redis.call('LLEN', KEYS[1])
if len < n then
  return {}
end

local result = {}
for i = 1, n do
  local u = redis.call('RPOP', KEYS[1])
  if not u then
    break
  end
  redis.call('SREM', KEYS[2], u)
  table.insert(result, u)
end

return result
";

    public RedisMatchmakingStateStore(IConnectionMultiplexer mux) => _db = mux.GetDatabase();

    public async Task<bool> TryRateLimitAsync(string userId, TimeSpan window)
    {
        return await _db.StringSetAsync(
            RedisKeys.RateLimit(userId),
            "1",
            expiry: window,
            when: When.NotExists);
    }

    public async Task<bool> EnqueueUserAsync(string userId)
    {
        var res = (int)await _db.ScriptEvaluateAsync(
            EnqueueScript,
            keys: new RedisKey[] { RedisKeys.QueuedSet, RedisKeys.Queue },
            values: new RedisValue[] { userId }                           
        );

        return res == 1;
    }

    public async Task<IReadOnlyList<string>> TryPopUsersAsync(int n)
    {
        var res = await _db.ScriptEvaluateAsync(
            PopNScript,
            keys: new RedisKey[] { RedisKeys.Queue, RedisKeys.QueuedSet }, 
            values: new RedisValue[] { (long)n }                          
        );

        if (res.IsNull)
            return Array.Empty<string>();

        var arr = (RedisResult[]?)res;
        if (arr is null || arr.Length == 0)
            return Array.Empty<string>();

        var list = new List<string>(arr.Length);

        foreach (var item in arr)
        {
            if (item.IsNull) continue;

            string? s = (string?)item;
            if (!string.IsNullOrWhiteSpace(s))
                list.Add(s);
        }

        return list;
    }

    public async Task<string?> GetMatchJsonAsync(string userId)
    {
        var v = await _db.StringGetAsync(RedisKeys.MatchByUser(userId));
        return v.HasValue ? v.ToString() : null;
    }

    public async Task SaveMatchForUsersAsync(string matchId, IReadOnlyList<string> userIds, TimeSpan ttl)
    {
        var payload = JsonSerializer.Serialize(new MatchResponse(matchId, userIds));

        var tasks = new List<Task>(userIds.Count);
        foreach (var u in userIds)
            tasks.Add(_db.StringSetAsync(RedisKeys.MatchByUser(u), payload, ttl));

        await Task.WhenAll(tasks);
    }
}
