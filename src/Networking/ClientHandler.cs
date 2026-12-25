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
            var context = new ClientContext();
            while (true)
            {
                int bytesRead = client.Receive(buffer);
                if (bytesRead == 0)
                {
                    // Console.WriteLine($"Connection closed for Thread: {Task.CurrentId}");
                    break;
                }
                // Console.WriteLine($" Curr Thread: {Task.CurrentId}");
                string request = Encoding.UTF8.GetString(buffer, 0, bytesRead);
                
                RedisCommand command = RespParser.Parse(request);
                
                if (command.Name.Equals("PSYNC", StringComparison.OrdinalIgnoreCase))
                {
                    await SendFullResyncAsync(client, serverConfig);

                    replicationManager.RegisterReplica(client);

                    continue;
                }
                string response = await commandHandler.ExecuteAsync(request, context, serverConfig);
                
                client.Send(Encoding.UTF8.GetBytes(response));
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
}