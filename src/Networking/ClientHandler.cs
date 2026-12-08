using System.Net.Sockets;
using System.Text;
using codecrafters_redis.Commands;
using codecrafters_redis.DTOs;
using codecrafters_redis.Utils;

namespace codecrafters_redis.Networking;

public static class ClientHandler
{
    public static async Task Handle(
        Socket client,
        CommandHandler commandHandler,
        ServerConfiguration serverConfig)
    {
        try
        {
            byte[] buffer = new byte[1024];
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
                string response = await commandHandler.ExecuteAsync(request, context, serverConfig);
                
                client.Send(Encoding.UTF8.GetBytes(response));
            }
        }
        finally{
            client.Close();
        }
    }
}