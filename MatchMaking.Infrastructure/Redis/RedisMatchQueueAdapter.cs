using MatchMaking.Application.Ports;
using StackExchange.Redis;

namespace MatchMaking.Infrastructure.Redis;

public sealed class RedisMatchQueueAdapter : IMatchQueue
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

    public RedisMatchQueueAdapter(IConnectionMultiplexer mux) => _db = mux.GetDatabase();

    public async Task EnqueueAsync(string userId, CancellationToken ct = default)
    {
        _ = await _db.ScriptEvaluateAsync(
            EnqueueScript,
            keys: new RedisKey[] { RedisKeys.QueuedSet, RedisKeys.Queue },
            values: new RedisValue[] { userId });
    }

    public async Task<IReadOnlyList<string>> TryDequeueBatchAsync(int n, CancellationToken ct = default)
    {
        var res = await _db.ScriptEvaluateAsync(
            PopNScript,
            keys: new RedisKey[] { RedisKeys.Queue, RedisKeys.QueuedSet },
            values: new RedisValue[] { (long)n });

        var arr = (RedisResult[])res!;
        if (arr.Length == 0) return Array.Empty<string>();

        var list = new List<string>(arr.Length);
        foreach (var item in arr)
        {
            var s = (string?)item;
            if (!string.IsNullOrWhiteSpace(s))
                list.Add(s);
        }
        return list;
    }
}
