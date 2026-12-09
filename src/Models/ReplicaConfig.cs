namespace codecrafters_redis.DTOs;

public class ReplicaConfig
{
    public string ReplicationId { get; set; }
    public long ReplicationOffset { get; set; }
}