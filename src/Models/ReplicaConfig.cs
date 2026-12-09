namespace codecrafters_redis.DTOs;

public class ReplicaConfig
{
    public string ReplicationId { get; set; } = Guid.NewGuid().ToString();
    public long ReplicationOffset { get; set; } = 0;
}