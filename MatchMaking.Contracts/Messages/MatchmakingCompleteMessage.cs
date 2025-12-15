namespace MatchMaking.Contracts.Messages;

public sealed record MatchmakingCompleteMessage(string MatchId, IReadOnlyList<string> UserIds);

