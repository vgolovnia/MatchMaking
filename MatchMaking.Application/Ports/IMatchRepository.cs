using MatchMaking.Application.Models;

namespace MatchMaking.Application.Ports;

public interface IMatchRepository
{
    Task<MatchResult?> GetByUserAsync(string userId, CancellationToken ct = default);
    Task SaveForUsersAsync(MatchResult match, TimeSpan ttl, CancellationToken ct = default);
}
