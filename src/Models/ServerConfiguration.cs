namespace codecrafters_redis.DTOs;

public class ServerConfiguration
{
    public string Role { get; set; } = nameof(ServerRole.master);
}

public enum ServerRole
{
    master,
    slave
}