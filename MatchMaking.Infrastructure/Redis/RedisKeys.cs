namespace MatchMaking.Infrastructure.Redis;

internal static class RedisKeys
{
    public const string Queue = "mm:queue";
    public const string QueuedSet = "mm:queued";

    public static string RateLimit(string userId) => $"mm:rl:{userId}";
    public static string MatchByUser(string userId) => $"mm:match:{userId}";
}
