namespace codecrafters_redis.DTOs;

public record StreamReadResult(
    string StreamName,
    List<StreamEntry> Entries
);