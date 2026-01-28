using MatchMaking.Application.Models;

namespace MatchMaking.Application.Ports;

public interface IMatchmakingEvents
{
    Task PublishSearchRequestedAsync(string userId, CancellationToken ct = default);
    Task PublishMatchCompletedAsync(MatchResult match, CancellationToken ct = default);
}
