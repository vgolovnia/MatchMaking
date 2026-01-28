namespace MatchMaking.Application.Ports;

public interface IMatchQueue
{
    Task EnqueueAsync(string userId, CancellationToken ct = default);
    Task<IReadOnlyList<string>> TryDequeueBatchAsync(int n, CancellationToken ct = default);
}
