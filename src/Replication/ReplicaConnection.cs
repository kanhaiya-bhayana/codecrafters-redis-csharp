using System.Globalization;
using System.Net.Sockets;
using System.Text;
using codecrafters_redis.Commands;
using codecrafters_redis.DTOs;
using codecrafters_redis.Protocol;

namespace codecrafters_redis.Replication;

public static class ReplicaConnection
{
    public static async Task ConnectToMasterAsync(
        string masterHost,
        int masterPort,
        int replicaPort,
        CommandHandler commandHandler,
        ServerConfiguration serverConfig)
    {
        using TcpClient tcpClient = new();
        await tcpClient.ConnectAsync(masterHost, masterPort);

        NetworkStream stream = tcpClient.GetStream();
        await SendCommandAsync(stream, ["PING"]);
        await SendCommandAsync(stream, ["REPLCONF", "listening-port", replicaPort.ToString()]);
        await SendCommandAsync(stream, ["REPLCONF", "capa", "psync2"]);
        string fullResync = await SendCommandAsync(stream, ["PSYNC", "?", "-1"]);

        if (!fullResync.StartsWith("+FULLRESYNC ", StringComparison.Ordinal))
        {
            throw new IOException($"Unexpected PSYNC response: {fullResync}");
        }

        string rdbHeader = await ReadLineAsync(stream);
        if (!rdbHeader.StartsWith('$') ||
            !int.TryParse(rdbHeader.AsSpan(1), NumberStyles.None, CultureInfo.InvariantCulture, out int rdbLength))
        {
            throw new IOException($"Invalid RDB bulk length: {rdbHeader}");
        }

        await ReadExactlyAsync(stream, rdbLength);

        Console.WriteLine("Replication handshake complete; waiting for master writes.");
        var replicationContext = new ClientContext();

        while (true)
        {
            var readResult = await ReadCommandAsync(stream);
            if (readResult is null)
                return;

            string request = readResult.Value.Request;
            int bytesRead = readResult.Value.BytesRead;

            RedisCommand command = RespParser.Parse(request);

            if (command.Name.Equals("REPLCONF", StringComparison.OrdinalIgnoreCase) &&
                command.Arguments.Length >= 2 &&
                command.Arguments[0].Equals("GETACK", StringComparison.OrdinalIgnoreCase) &&
                command.Arguments[1].Equals("*", StringComparison.Ordinal))
            {
                long offset = serverConfig.ReplicaConfig.ReplicationOffset;
                await stream.WriteAsync(RespCommandEncoder.EncodeCommand([
                    "REPLCONF", "ACK", offset.ToString(CultureInfo.InvariantCulture)]));

                serverConfig.ReplicaConfig.ReplicationOffset += bytesRead;
                continue;
            }

            await commandHandler.ExecuteAsync(request, replicationContext, serverConfig);

            serverConfig.ReplicaConfig.ReplicationOffset += bytesRead;
        }
    }

    private static async Task<string> SendCommandAsync(NetworkStream stream, string[] arguments)
    {
        await stream.WriteAsync(RespCommandEncoder.EncodeCommand(arguments));
        string response = await ReadLineAsync(stream);
        Console.WriteLine($"{arguments[0]} response {response}");
        return response;
    }

    private static async Task<(string Request, int BytesRead)?> ReadCommandAsync(NetworkStream stream)
    {
        string? arrayHeader = await ReadLineOrEndAsync(stream);
        if (arrayHeader is null)
            return null;

        int bytesRead = Encoding.UTF8.GetByteCount(arrayHeader) + 2;

        if (!arrayHeader.StartsWith('*') ||
            !int.TryParse(arrayHeader.AsSpan(1), NumberStyles.None, CultureInfo.InvariantCulture, out int count))
        {
            throw new IOException($"Expected RESP array, received: {arrayHeader}");
        }

        var arguments = new string[count];
        for (int i = 0; i < count; i++)
        {
            string bulkHeader = await ReadLineAsync(stream);
            bytesRead += Encoding.UTF8.GetByteCount(bulkHeader) + 2;

            if (!bulkHeader.StartsWith('$') ||
                !int.TryParse(bulkHeader.AsSpan(1), NumberStyles.None, CultureInfo.InvariantCulture, out int length))
            {
                throw new IOException($"Expected RESP bulk string, received: {bulkHeader}");
            }

            byte[] value = await ReadExactlyAsync(stream, length);
            await ReadExactlyAsync(stream, 2);
            bytesRead += length + 2;
            arguments[i] = Encoding.UTF8.GetString(value);
        }

        string request = Encoding.UTF8.GetString(
            RespCommandEncoder.EncodeCommand(arguments));

        return (request, bytesRead);
    }

    private static async Task<string> ReadLineAsync(NetworkStream stream)
    {
        return await ReadLineOrEndAsync(stream)
               ?? throw new EndOfStreamException("Master closed the replication connection.");
    }

    private static async Task<string?> ReadLineOrEndAsync(NetworkStream stream)
    {
        var line = new List<byte>();
        byte[] oneByte = new byte[1];

        while (true)
        {
            int read = await stream.ReadAsync(oneByte);
            if (read == 0)
            {
                if (line.Count == 0)
                    return null;
                throw new EndOfStreamException("Connection ended in the middle of a RESP line.");
            }

            line.Add(oneByte[0]);
            int length = line.Count;
            if (length >= 2 && line[length - 2] == '\r' && line[length - 1] == '\n')
            {
                return Encoding.UTF8.GetString(line.Take(length - 2).ToArray());
            }
        }
    }

    private static async Task<byte[]> ReadExactlyAsync(NetworkStream stream, int length)
    {
        byte[] result = new byte[length];
        int readTotal = 0;

        while (readTotal < length)
        {
            int read = await stream.ReadAsync(result.AsMemory(readTotal, length - readTotal));
            if (read == 0)
                throw new EndOfStreamException("Master closed the replication connection.");
            readTotal += read;
        }

        return result;
    }
}
