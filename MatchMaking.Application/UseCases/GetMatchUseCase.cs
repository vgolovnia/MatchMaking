using MatchMaking.Application.Models;
using MatchMaking.Application.Ports;

namespace MatchMaking.Application.UseCases;

public sealed class GetMatchUseCase
{
    private readonly IMatchRepository _repo;

    public GetMatchUseCase(IMatchRepository repo) => _repo = repo;

    public Task<MatchResult?> ExecuteAsync(string userId, CancellationToken ct = default)
        => _repo.GetByUserAsync(userId, ct);
}
