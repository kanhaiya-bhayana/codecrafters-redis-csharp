using System.Net.Sockets;
using System.Text;

namespace codecrafters_redis;

public static class ReplicationHandler
{
    public static async Task ConnectToMasterAsync(string masterHost, int masterPort)
    {
        try
        {
            using TcpClient tcpClient = new();
            
            await tcpClient.ConnectAsync(masterHost, masterPort);
            
            using var networkStream = tcpClient.GetStream();
            
            string pingCommand = "*1\r\n$4\r\nPING\r\n";
            
            byte[] pingBytes = System.Text.Encoding.UTF8.GetBytes(pingCommand);
            
            await networkStream.WriteAsync(pingBytes);
            
            byte[] buffer = new byte[1024];
            
            int read = await networkStream.ReadAsync(buffer);
            
            string response = Encoding.UTF8.GetString(buffer, 0, read);
            Console.WriteLine($"Response from master: {response}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error connecting to master: {ex.Message}");
        }
    }
}