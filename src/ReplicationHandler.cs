using System.Net.Sockets;
using System.Text;

namespace codecrafters_redis;

public static class ReplicationHandler
{
    public static async Task ConnectToMasterAsync(
        string masterHost, 
        int masterPort,
        int replicaPort)
    {
        try
        {
            using TcpClient tcpClient = new();
            
            await tcpClient.ConnectAsync(masterHost, masterPort);
            
            NetworkStream networkStream = tcpClient.GetStream();
            
            // Send PING command to master
            await SendCommandAsync(networkStream, ["PING"]);
            
            // Send REPLCONF listening-port
            await SendCommandAsync(
                networkStream, 
                ["REPLCONF", "listening-port", replicaPort.ToString()]);
            
            // Send REPLCONF capa psync2
            await SendCommandAsync(
                networkStream, 
                ["REPLCONF", "capa", "psync2"]);
            
            
            // Send PSYNC command to master
            await SendCommandAsync(
                networkStream,
                ["PSYNC", "?", "-1"]);
            // Keep the connection alive for subsequent replication steps.
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error connecting to master: {ex.Message}");
        }
    }
    
    private static async Task SendCommandAsync(NetworkStream networkStream, string[] arguments)
    {
        var request = new StringBuilder();
        
        request.Append($"*{arguments.Length}\r\n");

        foreach (var argument in arguments)
        {
            int length = Encoding.UTF8.GetByteCount(argument);
            request.Append($"${length}\r\n{argument}\r\n");
        }
        
        byte[] requestBytes = Encoding.UTF8.GetBytes(request.ToString());
        
        await networkStream.WriteAsync(requestBytes);
        
        byte[] buffer = new byte[4096];
        
        int bytesRead = await networkStream.ReadAsync(buffer);

        if (bytesRead == 0)
        {
            throw new IOException("Master closed the connection");
        }
        
        string response = Encoding.UTF8.GetString(buffer, 0, bytesRead);
        
        Console.WriteLine($"{arguments[0]} response {response.Trim()}");
    }
    
}