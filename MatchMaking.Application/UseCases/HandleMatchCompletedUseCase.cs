using MatchMaking.Application.Models;
using MatchMaking.Application.Ports;

namespace MatchMaking.Application.UseCases;

public sealed class HandleMatchCompletedUseCase
{
    private readonly IMatchRepository _repo;

    public HandleMatchCompletedUseCase(IMatchRepository repo) => _repo = repo;

    public Task ExecuteAsync(MatchResult match, TimeSpan ttl, CancellationToken ct = default)
        => _repo.SaveForUsersAsync(match, ttl, ct);
}
