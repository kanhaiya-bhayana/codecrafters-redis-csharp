namespace codecrafters_redis.Replication;

public class EmptyRdb
{
    private const string Base64 =
        "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog==";
    public static byte[] GetBytes()
    {
        return Convert.FromBase64String(Base64);
    }
}