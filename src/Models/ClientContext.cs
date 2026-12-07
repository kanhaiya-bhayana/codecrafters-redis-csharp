namespace codecrafters_redis.DTOs;

public class ClientContext
{
    public bool IsInTransaction { get; set; }

    public List<string> QueuedCommands { get; } = [];

    public Dictionary<string, long> WatchedKeys { get; } = [];
}