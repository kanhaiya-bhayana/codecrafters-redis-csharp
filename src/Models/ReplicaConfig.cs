namespace codecrafters_redis.DTOs;

public class ReplicaConfig
{
    public string ReplicationId { get; set; } = string.Empty;
    public long ReplicationOffset { get; set; } = 0;
}