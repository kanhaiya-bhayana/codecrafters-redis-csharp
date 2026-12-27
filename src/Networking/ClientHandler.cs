using System.Net.Sockets;
using System.Text;
using codecrafters_redis.Commands;
using codecrafters_redis.DTOs;
using codecrafters_redis.Protocol;
using codecrafters_redis.Replication;

namespace codecrafters_redis.Networking;

public static class ClientHandler
{
    public static async Task Handle(
        Socket client,
        CommandHandler commandHandler,
        ServerConfiguration serverConfig,
        ReplicationManager replicationManager)
    {
        try
        {
            byte[] buffer = new byte[4096];
            var pending = new List<byte>();
            var context = new ClientContext();

            while (true)
            {
                int bytesRead = client.Receive(buffer);
                if (bytesRead == 0)
                    break;

                pending.AddRange(buffer.AsSpan(0, bytesRead).ToArray());

                while (TryReadCompleteRespRequest(pending, out string request, out int consumed))
                {
                    pending.RemoveRange(0, consumed);

                    RedisCommand command = RespParser.Parse(request);

                    if (command.Name.Equals("PSYNC", StringComparison.OrdinalIgnoreCase))
                    {
                        await SendFullResyncAsync(client, serverConfig);
                        replicationManager.RegisterReplica(client);
                        continue;
                    }

                    if (command.Name.Equals("REPLCONF", StringComparison.OrdinalIgnoreCase) &&
                        command.Arguments.Length >= 2 &&
                        command.Arguments[0].Equals("ACK", StringComparison.OrdinalIgnoreCase) &&
                        long.TryParse(command.Arguments[1], out long replicaOffset))
                    {
                        replicationManager.UpdateReplicaOffset(client, replicaOffset);
                        continue;
                    }

                    string response = await commandHandler.ExecuteAsync(request, context, serverConfig);
                    client.Send(Encoding.UTF8.GetBytes(response));
                }
            }
        }
        catch (SocketException ex) when (
            ex.SocketErrorCode == SocketError.ConnectionReset ||
            ex.SocketErrorCode == SocketError.ConnectionAborted)
        {
            Console.WriteLine(
                $"Client disconnected: {ex.SocketErrorCode}");
        }
        catch (ObjectDisposedException)
        {
            Console.WriteLine("Socket was already closed.");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Unexpected error: {ex}");
        }
        finally{
            replicationManager.RemoveReplica(client);
            client.Close();
        }
    }

    private static async Task SendFullResyncAsync(
        Socket client,
        ServerConfiguration config)
    {
        // Step 1: FULLRESYNC
        string fullResync = 
            $"+FULLRESYNC {config.ReplicaConfig.ReplicationId} " +
            $"{config.ReplicaConfig.ReplicationOffset}\r\n";
        
        await SendAllAsync(client, Encoding.UTF8.GetBytes(fullResync));
        
        // Step 2: Send RDB file
        byte[] rdbFile = EmptyRdb.GetBytes();
        
        string header = $"${rdbFile.Length}\r\n";
        
        await SendAllAsync(client, Encoding.ASCII.GetBytes(header));
        
        // Step 3: Send raw binary payload
        await SendAllAsync(client, rdbFile);
    }

    private static async Task SendAllAsync(Socket client, byte[] bytes)
    {
        int sent = 0;
        while (sent < bytes.Length)
        {
            int count = await client.SendAsync(
                bytes.AsMemory(sent),
                SocketFlags.None);
            if (count == 0)
                throw new IOException("Socket closed while sending replication data.");
            sent += count;
        }
    }

    private static bool TryReadCompleteRespRequest(List<byte> pending, out string request, out int consumed)
    {
        request = string.Empty;
        consumed = 0;

        if (pending.Count == 0)
            return false;

        int arrayHeaderEnd = FindCrlf(pending, 0);
        if (arrayHeaderEnd < 0)
            return false;

        string arrayHeader = Encoding.ASCII.GetString(pending.ToArray(), 0, arrayHeaderEnd);
        if (!arrayHeader.StartsWith('*') ||
            !int.TryParse(arrayHeader.AsSpan(1), out int count))
        {
            return false;
        }

        int position = arrayHeaderEnd + 2;

        for (int i = 0; i < count; i++)
        {
            if (position >= pending.Count)
                return false;

            int bulkHeaderEnd = FindCrlf(pending, position);
            if (bulkHeaderEnd < 0)
                return false;

            string bulkHeader = Encoding.ASCII.GetString(
                pending.ToArray(), position, bulkHeaderEnd - position);

            if (!bulkHeader.StartsWith('$') ||
                !int.TryParse(bulkHeader.AsSpan(1), out int length))
            {
                return false;
            }

            position = bulkHeaderEnd + 2;
            if (position + length + 2 > pending.Count)
                return false;

            position += length + 2;
        }

        consumed = position;
        request = Encoding.UTF8.GetString(pending.ToArray(), 0, consumed);
        return true;
    }

    private static int FindCrlf(List<byte> bytes, int startIndex)
    {
        for (int i = startIndex; i < bytes.Count - 1; i++)
        {
            if (bytes[i] == '\r' && bytes[i + 1] == '\n')
                return i;
        }

        return -1;
    }
}