namespace MatchMaking.Application.Ports;

public interface IRateLimiter
{
    Task<bool> AllowAsync(string userId, TimeSpan window, CancellationToken ct = default);
}
