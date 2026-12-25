using System.Text;

namespace codecrafters_redis.Protocol;

public static class RespCommandEncoder
{
    public static byte[] EncodeCommand(IEnumerable<string> arguments)
    {
        string[] items = arguments.ToArray();
        var encoded = new StringBuilder();
        encoded.Append($"*{items.Length}\r\n");

        foreach (string item in items)
        {
            int byteLength = Encoding.UTF8.GetByteCount(item);
            encoded.Append($"${byteLength}\r\n{item}\r\n");
        }

        return Encoding.UTF8.GetBytes(encoded.ToString());
    }
}

