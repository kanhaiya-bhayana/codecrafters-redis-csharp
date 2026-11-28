namespace codecrafters_redis.DTOs;

public record RedisStream(
    List<StreamEntry> Entries) : IRedisValue
{
    public StreamId Add(StreamId id, Dictionary<string, string> fields)
    {
        Entries.Add(new StreamEntry(id, fields));
        return id;
    }
}


public record StreamEntry(
    StreamId Id,
    Dictionary<string, string> Fields
);

public record StreamId(
    long TimeStamp,
    long Sequence
) : IComparable<StreamId>
{
    public int CompareTo(StreamId? other)
    {
        if (other == null) return 1;
        var timeStampComparison = TimeStamp.CompareTo(other.TimeStamp);
        if (timeStampComparison != 0)
        {
            return timeStampComparison;
        }
        return Sequence.CompareTo(other.Sequence);
    }

    public override string ToString() => $"{TimeStamp}-{Sequence}";
}