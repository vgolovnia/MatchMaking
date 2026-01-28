using MatchMaking.Application.Models;
using MatchMaking.Application.Ports;

namespace MatchMaking.Application.UseCases;

public sealed class TryMakeMatchUseCase
{
    private readonly IMatchQueue _queue;
    private readonly IMatchmakingEvents _events;

    public TryMakeMatchUseCase(IMatchQueue queue, IMatchmakingEvents events)
    {
        _queue = queue;
        _events = events;
    }

    public async Task<bool> ExecuteAsync(int matchSize, CancellationToken ct = default)
    {
        if (matchSize <= 0) matchSize = 3;

        var users = await _queue.TryDequeueBatchAsync(matchSize, ct);
        if (users.Count != matchSize)
            return false;

        var match = new MatchResult(Guid.NewGuid().ToString(), users);
        await _events.PublishMatchCompletedAsync(match, ct);

        return true;
    }
}
