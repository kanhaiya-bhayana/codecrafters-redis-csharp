namespace codecrafters_redis.DTOs;

public class ServerConfiguration
{
    public string Role { get; set; } = nameof(ServerRole.master);
    
    public int Port { get; init; } = 6379;
    
    public string? MasterHost { get; set; }
    
    public int? MasterPort { get; set; }

    public bool IsReplica =>
        MasterHost is not null;

    public ReplicaConfig ReplicaConfig { get; set; } = new();
}

public enum ServerRole
{
    master,
    slave
}