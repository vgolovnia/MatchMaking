namespace MatchMaking.Contracts.State.Interfaces;

public interface IMatchmakingStateStore
{
    Task<bool> TryRateLimitAsync(string userId, TimeSpan window);
    Task<bool> EnqueueUserAsync(string userId);
    Task<IReadOnlyList<string>> TryPopUsersAsync(int n);
    Task<string?> GetMatchJsonAsync(string userId);
    Task SaveMatchForUsersAsync(string matchId, IReadOnlyList<string> userIds, TimeSpan ttl);
}
