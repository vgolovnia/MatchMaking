namespace MatchMaking.Contracts.Http;

public sealed record MatchResponse(string MatchId, IReadOnlyList<string> UserIds);

