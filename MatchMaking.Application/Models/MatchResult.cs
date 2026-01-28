namespace MatchMaking.Application.Models;

public sealed record MatchResult(string MatchId, IReadOnlyList<string> UserIds);