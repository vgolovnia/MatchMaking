using MatchMaking.Application.Ports;

namespace MatchMaking.Application.UseCases;

public enum SearchMatchOutcome
{
    Accepted,
    RateLimited
}

public sealed class SearchMatchUseCase
{
    private readonly IMatchRepository _repo;
    private readonly IRateLimiter _rateLimiter;
    private readonly IMatchQueue _queue;
    private readonly IMatchmakingEvents _events;

    public SearchMatchUseCase(
        IMatchRepository repo,
        IRateLimiter rateLimiter,
        IMatchQueue queue,
        IMatchmakingEvents events)
    {
        _repo = repo;
        _rateLimiter = rateLimiter;
        _queue = queue;
        _events = events;
    }

    public async Task<SearchMatchOutcome> ExecuteAsync(
        string userId,
        TimeSpan rateLimitWindow,
        CancellationToken ct = default)
    {
        var existing = await _repo.GetByUserAsync(userId, ct);
        if (existing is not null)
            return SearchMatchOutcome.Accepted;

        var allowed = await _rateLimiter.AllowAsync(userId, rateLimitWindow, ct);
        if (!allowed)
            return SearchMatchOutcome.RateLimited;

        await _queue.EnqueueAsync(userId, ct);
        await _events.PublishSearchRequestedAsync(userId, ct);

        return SearchMatchOutcome.Accepted;
    }
}
