namespace codecrafters_redis.DTOs;

public class ServerConfiguration
{
    public string Role { get; set; } = nameof(ServerRole.master);

    public ReplicaConfig ReplicaConfig { get; set; } = new();
}

public enum ServerRole
{
    master,
    slave
}